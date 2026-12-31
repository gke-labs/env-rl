#!/usr/bin/env bash
#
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

# Copy SWE-bench task images into a registry the cluster's nodes can pull
# from, with crane. Each tag is resolved to its digest in SRC_REPO and copied
# by that digest to the same tag in DST_REPO, so a tag that moves upstream
# cannot change what was copied; a tag whose digest already matches in
# DST_REPO is skipped. Shared mirrors may deny the cluster's pull identities,
# so every image the benchmark uses must live in a registry those identities can
# read. With Artifact Registry on GKE, plain pulls on Workload Identity clusters
# use the atelet identity
# (principal://iam.googleapis.com/projects/PROJECT_NUMBER/locations/global/workloadIdentityPools/PROJECT_ID.svc.id.goog/subject/ns/ate-system/sa/atelet),
# while host-network streaming plugins (such as the GKE Image Streaming plugin)
# and non-Workload-Identity nodes use the node service account. Grant
# roles/artifactregistry.reader to both (or to the atelet principal on Workload
# Identity clusters without host-network streaming).
#
#   mirror-images.sh SRC_REPO DST_REPO TAGS_FILE [PARALLEL]
#
# TAGS_FILE has one tag per line (blank lines and `#` comments are ignored;
# duplicates are deduplicated while preserving order), for example
#   crane ls SRC_REPO | grep -v -- '-zran$' > tags.txt
# Optional environment variables:
#   CRANE_TOKEN_TTL       seconds before refreshing the minted gcloud OAuth token (default 2700).
#   CRANE_MAX_ATTEMPTS    total attempts per crane call on transient errors (default 5).
#   CRANE_RETRY_BASE_SEC  initial exponential backoff delay in seconds (default 1). Doubles up to
#                         60 s; 0 disables sleeping; values above 60 are kept without clamping down.
#
# Needs crane and python3 on PATH. For target Google registries requiring gcloud
# auth (or Docker configs using docker-credential-gcloud), parallel workers share
# one OAuth token minted via `gcloud auth print-access-token` in a private
# temporary DOCKER_CONFIG, refreshed periodically and on HTTP 401.

set -o errexit -o nounset -o pipefail

if [[ $# -lt 3 ]]; then
  echo "usage: $0 SRC_REPO DST_REPO TAGS_FILE [PARALLEL]" >&2
  exit 2
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=hack/util/crane-mirror.sh
source "${SCRIPT_DIR}/../../hack/util/crane-mirror.sh"

SRC="$1"
DST="$2"
TAGS="$3"
PARALLEL="${4:-8}"

while [[ "${SRC}" == */ ]]; do SRC="${SRC%/}"; done
while [[ "${DST}" == */ ]]; do DST="${DST%/}"; done
if [[ -z "${SRC}" || -z "${DST}" ]]; then
  echo "SRC_REPO and DST_REPO must not be empty" >&2
  exit 2
fi
if [[ ! -r "${TAGS}" || -d "${TAGS}" ]]; then
  echo "tags file is not a readable file: ${TAGS}" >&2
  exit 2
fi
if [[ ! "${PARALLEL}" =~ ^[1-9][0-9]*$ ]]; then
  echo "PARALLEL must be a positive integer (got '${PARALLEL}')" >&2
  exit 2
fi

crane_mirror_validate_config || exit $?
command -v crane >/dev/null || { echo "crane not found on PATH" >&2; exit 1; }
command -v python3 >/dev/null || { echo "python3 not found on PATH" >&2; exit 1; }

tmp="$(mktemp -d)"
chmod 700 "${tmp}"
xargs_pid=""

# shellcheck disable=SC2329
cleanup() {
  local rc=$?
  trap - EXIT INT TERM
  crane_stop_supervisor "${xargs_pid}"
  xargs_pid=""
  rm -rf "${tmp}"
  exit "${rc}"
}

# shellcheck disable=SC2329
on_signal() {
  local sig="$1"
  trap '' INT TERM
  crane_stop_supervisor "${xargs_pid}"
  xargs_pid=""
  trap - EXIT INT TERM
  rm -rf "${tmp}"
  kill -"${sig}" "$$"
}

trap cleanup EXIT
trap 'on_signal INT' INT
trap 'on_signal TERM' TERM

copy_one() {
  local tag="$1" src_digest dst_digest
  if [[ "${tag}" =~ [[:space:]] ]]; then
    echo "FAILED ${tag}: tag contains whitespace" >&2
    return 1
  fi
  src_digest="$(crane_run_capture digest -- "${SRC}:${tag}")" || {
    echo "FAILED ${tag}: failed to resolve in ${SRC}" >&2
    return 1
  }
  if ! crane_is_valid_digest "${src_digest}"; then
    echo "FAILED ${tag}: invalid digest returned from ${SRC}" >&2
    return 1
  fi
  dst_digest="$(crane_digest_if_present "${DST}:${tag}")" || {
    echo "FAILED ${tag}: failed to inspect ${DST}" >&2
    return 1
  }
  if [[ -n "${dst_digest}" && "${dst_digest}" == "${src_digest}" ]]; then
    printf 'skip %s (same digest)\n' "${tag}"
    return 0
  fi
  if crane_run copy -- "${SRC}@${src_digest}" "${DST}:${tag}"; then
    printf 'copied %s %s\n' "${tag}" "${src_digest}"
  else
    echo "FAILED ${tag}" >&2
    return 1
  fi
}

python3 - "${TAGS}" "${tmp}/tags.nul" <<'PY'
import sys
seen: set[str] = set()
with open(sys.argv[1], encoding="utf-8") as src, open(sys.argv[2], "wb") as dst:
    for line in src:
        s = line.strip()
        if not s or s.startswith("#") or s in seen:
            continue
        seen.add(s)
        dst.write(s.encode("utf-8") + b"\0")
PY

xargs_rc=0
if [[ -s "${tmp}/tags.nul" ]]; then
  crane_auth_init "${tmp}" - "${SRC}" "${DST}" || exit $?
  crane_mirror_export
  export -f copy_one
  export SRC DST

  # shellcheck disable=SC2016
  worker_cmd='set -uo pipefail; [[ -n "${1:-}" ]] || exit 0; copy_one "$1"'
  crane_run_xargs_supervised "${tmp}/tags.nul" "${PARALLEL}" "${worker_cmd}" &
  xargs_pid=$!
  wait "${xargs_pid}" || xargs_rc=$?
  xargs_pid=""
fi

if [[ "${xargs_rc}" -ne 0 ]]; then
  exit 1
fi
