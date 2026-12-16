#!/usr/bin/env bash

# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Verifies sandboxenv-rl build, vet, and race tests against upstream Substrate, a replaced fork,
# or a custom ref/module@ref/local dir.
#
# What it does:
#   1. Backs up go.mod, go.sum, and any active go.work to a temporary directory.
#   2. Installs an EXIT trap ensuring original module and workspace files are restored on exit.
#   3. For local directories: initializes a temporary go.work pointing to the local checkout.
#   4. For remote references:
#      - When go.mod has no module-to-module replace (and no <module>@<ref> override is passed):
#        updates go.mod via `go get go.ate.dev/substrate@<ref>` (defaulting to `release-1.0`).
#      - When go.mod replaces go.ate.dev/substrate with a fork (or <module>@<ref> is passed, e.g.
#        `github.com/gke-labs/substrate-rl@substrate-1.1`): resolves non-semver branch/tag refs
#        to a Go pseudo-version, runs `go mod edit -replace` and `go mod tidy` (with GOWORK=off).
#   5. Executes `go build ./...`, `go vet ./...`, and `go test -race ./...`.
#   6. Restores original go.mod, go.sum, and workspace state cleanly.
#
# When it runs:
#   Local only / manual compatibility verification. Wrapped by `make check-substrate-head`
#   and flake app `nix run .#check-substrate-head`.
#
# How to run:
#   - `make check-substrate-head` (preferred; auto-selects Nix or Docker)
#   - `nix run .#check-substrate-head -- [args]`
#   - Direct: `./hack/ci/check-substrate-head.sh [PATH_OR_REF]`
#   Examples:
#     make check-substrate-head
#     make check-substrate-head ARGS=release-1.0
#     make check-substrate-head ARGS=main
#     make check-substrate-head ARGS=github.com/gke-labs/substrate-rl@substrate-1.1
#     make check-substrate-head ARGS=../substrate
#     ./hack/ci/check-substrate-head.sh /path/to/substrate
#
# Prerequisites:
#   - Go toolchain (matching go.mod / Nix devShell).
#   - Network access to go.ate.dev / GitHub (if testing remote ref) or local substrate directory.
#
# Environment variables:
#   GOWORK  (unset)  Optional path to go.work workspace (overridden internally during test)
#
# Outputs / exit codes:
#   - Outputs go build, vet, and test logs to stdout/stderr.
#   - Side effects: temporary go.work or go.mod change (always restored before exit).
#   - Exits with code 0 on success, or the failure code of the failing go step.
#
# Troubleshooting:
#   - See docs/chores/troubleshooting.md for working tree restoration guarantees
#     and Substrate breaking API change analysis.
#
# See also:
#   hack/ci/ensure-substrate.sh, Makefile, go.mod.

set -euo pipefail

# Defaults when go.mod tracks upstream go.ate.dev/substrate vs. gke-labs/substrate-rl.
DEFAULT_SUBSTRATE_REF="release-1.0"
DEFAULT_FORK_REF="substrate-1.1"

if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
  echo "Usage: $0 [PATH_OR_REF]"
  echo "Verifies sandboxenv-rl compatibility against Substrate (local path, ref, or <module>@<ref>)."
  echo "Defaults to ${DEFAULT_SUBSTRATE_REF} for upstream go.ate.dev/substrate, or ${DEFAULT_FORK_REF} when replaced with github.com/gke-labs/substrate-rl."
  exit 0
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

cd "${REPO_ROOT}"

# Preserve go.mod, go.sum, and any existing go.work on exit so runs do not dirty the workspace
TMP_DIR="$(mktemp -d)"
cp go.mod "${TMP_DIR}/go.mod"
cp go.sum "${TMP_DIR}/go.sum"

HAD_GOWORK=0
if [[ -f go.work ]]; then
  cp go.work "${TMP_DIR}/go.work"
  HAD_GOWORK=1
  if [[ -f go.work.sum ]]; then
    cp go.work.sum "${TMP_DIR}/go.work.sum"
  fi
fi

cleanup() {
  local exit_code=$?
  echo "==> Restoring original go.mod, go.sum, and workspace state..."
  cp "${TMP_DIR}/go.mod" go.mod
  cp "${TMP_DIR}/go.sum" go.sum
  if [[ "${HAD_GOWORK}" == "1" ]]; then
    cp "${TMP_DIR}/go.work" go.work
    if [[ -f "${TMP_DIR}/go.work.sum" ]]; then
      cp "${TMP_DIR}/go.work.sum" go.work.sum
    else
      rm -f go.work.sum
    fi
  else
    rm -f go.work go.work.sum
  fi
  rm -rf "${TMP_DIR}"
  exit "${exit_code}"
}
trap cleanup EXIT

resolve_pseudo_version() {
  local mod_path="$1"
  local ref="$2"
  if [[ "${ref}" =~ ^v[0-9]+\.[0-9]+\.[0-9]+ ]]; then
    echo "${ref}"
    return 0
  fi
  local repo_url="https://${mod_path}.git"
  local scratch="${TMP_DIR}/ref-resolve"
  rm -rf "${scratch}"
  git init -q "${scratch}"
  git -C "${scratch}" fetch -q --depth=1 "${repo_url}" "${ref}"
  local sha ts
  sha="$(git -C "${scratch}" rev-parse FETCH_HEAD)"
  ts="$(TZ=UTC0 git -C "${scratch}" show -s --format='%cd' --date='format-local:%Y%m%d%H%M%S' FETCH_HEAD)"
  echo "v0.0.0-${ts}-${sha:0:12}"
}

SUBSTRATE_TARGET="${1:-}"

if [[ -n "${SUBSTRATE_TARGET}" && -d "${SUBSTRATE_TARGET}" ]]; then
  TARGET_PATH="$(cd "${SUBSTRATE_TARGET}" && pwd)"
  COMMIT_INFO="$(git -C "${TARGET_PATH}" rev-parse --short HEAD 2>/dev/null || echo "local")"
  echo "==> Checking against local substrate checkout at ${TARGET_PATH} (commit: ${COMMIT_INFO})..."
  # Use a temporary go.work workspace instead of editing go.mod directly
  rm -f go.work go.work.sum
  go work init . "${TARGET_PATH}"
else
  # Disable workspace mode so go list / go get / go mod edit operate on go.mod directly
  export GOWORK=off
  REPLACE_PATH="$(go list -m -f '{{if .Replace}}{{.Replace.Path}}{{end}}' go.ate.dev/substrate)"
  REPLACE_VER="$(go list -m -f '{{if .Replace}}{{.Replace.Version}}{{end}}' go.ate.dev/substrate)"
  PINNED_VERSION="$(go list -m -f '{{if .Replace}}{{.Replace.Path}}@{{.Replace.Version}}{{else}}go.ate.dev/substrate@{{.Version}}{{end}}' go.ate.dev/substrate)"

  TARGET_MOD=""
  TARGET_REF=""
  if [[ "${SUBSTRATE_TARGET}" == *@* ]]; then
    TARGET_MOD="${SUBSTRATE_TARGET%%@*}"
    TARGET_REF="${SUBSTRATE_TARGET#*@}"
  elif [[ -n "${REPLACE_PATH}" && -n "${REPLACE_VER}" ]]; then
    TARGET_MOD="${REPLACE_PATH}"
    if [[ "${REPLACE_PATH}" == "github.com/gke-labs/substrate-rl" ]]; then
      TARGET_REF="${SUBSTRATE_TARGET:-${DEFAULT_FORK_REF}}"
    else
      TARGET_REF="${SUBSTRATE_TARGET:-HEAD}"
    fi
  else
    TARGET_MOD="go.ate.dev/substrate"
    TARGET_REF="${SUBSTRATE_TARGET:-${DEFAULT_SUBSTRATE_REF}}"
  fi

  if [[ "${TARGET_MOD}" == "go.ate.dev/substrate" ]]; then
    if [[ -n "${REPLACE_PATH}" ]]; then
      go mod edit -dropreplace=go.ate.dev/substrate
    fi
    echo "==> Checking against remote go.ate.dev/substrate@${TARGET_REF}..."
    go get "go.ate.dev/substrate@${TARGET_REF}"
    RESOLVED_VERSION="$(go list -m -f '{{.Version}}' go.ate.dev/substrate)"
    echo "==> Resolved go.ate.dev/substrate@${TARGET_REF} to ${RESOLVED_VERSION} (go.mod pin: ${PINNED_VERSION})"
    if [[ "${TARGET_REF}" != "${DEFAULT_SUBSTRATE_REF}" ]]; then
      echo "NOTE: go.mod pin is ${PINNED_VERSION}; substrate@${TARGET_REF} resolved to ${RESOLVED_VERSION}." >&2
    fi
  else
    echo "==> Checking against replaced substrate ${TARGET_MOD}@${TARGET_REF}..."
    RESOLVED_VER="$(resolve_pseudo_version "${TARGET_MOD}" "${TARGET_REF}")"
    go mod edit -replace "go.ate.dev/substrate=${TARGET_MOD}@${RESOLVED_VER}"
    go mod tidy
    RESOLVED_VERSION="$(go list -m -f '{{if .Replace}}{{.Replace.Path}}@{{.Replace.Version}}{{else}}{{.Version}}{{end}}' go.ate.dev/substrate)"
    echo "==> Resolved ${TARGET_MOD}@${TARGET_REF} to ${RESOLVED_VERSION} (go.mod pin: ${PINNED_VERSION})"
  fi
fi

echo "==> Running go build..."
go build ./...

echo "==> Running go vet..."
go vet ./...

echo "==> Running go test (-race)..."
go test -race ./...

echo "==> Substrate compatibility check passed!"
