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

# Render and register GPU ActorTemplates for examples/gpu-rl-eval.
#
# Sets snapshotConfig.preferredFidelity to SNAPSHOT_FIDELITY_ROOTFS and
# disables golden snapshots until `ate-env manifest template` exposes flags for
# them (https://github.com/gke-labs/env-rl/issues/216). Adds the reserved key
# rl.ate.dev/nvidia-gpu to workerSelector.matchLabels, which Substrate builds
# with GPU placement opt-in (gke-labs/substrate-rl#61) require for an actor to
# land on a GPU worker; workerpool.yaml carries the matching pool label.
#
# Required (at least one):
#   RSI_IMAGE         digest-pinned RSI-bench tasks/improve-pdhg image
#   MLE_IMAGE         digest-pinned MLE-bench environment image
# Optional:
#   GUEST_IMAGE       digest-pinned ate-env-guest image (omit when ate-env has
#                     a baked-in release default)
#   SNAPSHOTS_BUCKET  per-template snapshot object-storage URI, e.g.
#                     gs://bucket/prefix/ (requires Substrate's
#                     PerTemplateSnapshotLocation preview gate; passes --preview
#                     to kubectl-ate)
#   WORKERPOOL        WorkerPool label value (default: gpu-rl-eval)
#   ATESPACE          Substrate atespace (default: ate-env)
#   RSI_TEMPLATE      ActorTemplate name for RSI_IMAGE (default: gpu-rsi-pdhg)
#   MLE_TEMPLATE      ActorTemplate name for MLE_IMAGE (default: gpu-mle-bench)
#   CPU               actor CPU limit (default: 4)
#   MEMORY            actor memory limit (default: 12Gi)
#   ATE_ENV           ate-env binary (default: ate-env)
#   KUBECTL_ATE       kubectl-ate binary (default: kubectl-ate)
#   KUBECTL_CONTEXT   optional kubeconfig context passed to kubectl-ate
#   PYTHON            python3 binary that patches snapshotConfig and the GPU worker selector
#                     (default: python3)
#
# Pass --dry-run to print rendered ActorTemplate YAML without calling kubectl-ate.
set -euo pipefail

DRY_RUN=0
if [ "$#" -gt 1 ]; then
  echo "usage: $0 [--dry-run]" >&2
  exit 2
elif [ "$#" -eq 1 ]; then
  if [ "$1" = "--dry-run" ]; then
    DRY_RUN=1
  else
    echo "usage: $0 [--dry-run]" >&2
    exit 2
  fi
fi

RSI_IMAGE="${RSI_IMAGE:-}"
MLE_IMAGE="${MLE_IMAGE:-}"
if [ -z "${RSI_IMAGE}" ] && [ -z "${MLE_IMAGE}" ]; then
  echo "error: set RSI_IMAGE and/or MLE_IMAGE to a digest-pinned image (repo@sha256:...)" >&2
  exit 2
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
GUEST_IMAGE="${GUEST_IMAGE:-}"
SNAPSHOTS_BUCKET="${SNAPSHOTS_BUCKET:-}"
WORKERPOOL="${WORKERPOOL:-gpu-rl-eval}"
ATESPACE="${ATESPACE:-ate-env}"
RSI_TEMPLATE="${RSI_TEMPLATE:-gpu-rsi-pdhg}"
MLE_TEMPLATE="${MLE_TEMPLATE:-gpu-mle-bench}"
CPU="${CPU:-4}"
MEMORY="${MEMORY:-12Gi}"
ATE_ENV="${ATE_ENV:-ate-env}"
KUBECTL_ATE="${KUBECTL_ATE:-kubectl-ate}"
KUBECTL_CONTEXT="${KUBECTL_CONTEXT:-}"
PYTHON="${PYTHON:-python3}"

printed=0

register_one() {
  local name="$1"
  local rootfs_image="$2"
  local workspace="$3"
  shift 3

  local -a cmd=(
    "${ATE_ENV}" manifest template
    --template "${name}"
    --atespace "${ATESPACE}"
    --workerpool "${WORKERPOOL}"
    --rootfs-image "${rootfs_image}"
    --workspace "${workspace}"
    --cpu "${CPU}"
    --memory "${MEMORY}"
    --wakeup-timeout 300s
  )
  if [ -n "${GUEST_IMAGE}" ]; then
    cmd+=(--guest-image "${GUEST_IMAGE}")
  fi
  if [ -n "${SNAPSHOTS_BUCKET}" ]; then
    cmd+=(--snapshots-bucket "${SNAPSHOTS_BUCKET}")
  fi
  if [ "$#" -gt 0 ]; then
    cmd+=("$@")
  fi

  # Capture ate-env's output first, so an ate-env error (for example a
  # missing --guest-image) stops here with ate-env's own message instead of
  # reaching the snapshotConfig / GPU selector patcher with empty input.
  local manifest rendered
  if ! manifest="$("${cmd[@]}")"; then
    echo "error: ${ATE_ENV} manifest template failed for ${name}; see the message above" >&2
    exit 1
  fi
  rendered="$(printf '%s\n' "${manifest}" | "${PYTHON}" "${SCRIPT_DIR}/_gpu_rl_common.py")"

  if [ "${DRY_RUN}" -eq 1 ]; then
    if [ "${printed}" -eq 1 ]; then
      printf -- '---\n'
    fi
    printf '%s\n' "${rendered}"
    printed=1
    return
  fi

  local -a kcmd=("${KUBECTL_ATE}")
  if [ -n "${KUBECTL_CONTEXT}" ]; then
    kcmd+=(--context "${KUBECTL_CONTEXT}")
  fi
  if [ -n "${SNAPSHOTS_BUCKET}" ]; then
    kcmd+=(--preview)
  fi
  kcmd+=(create actor-template -f -)

  printf '%s\n' "${rendered}" | "${kcmd[@]}" >/dev/null
  echo "registered ${ATESPACE}/${name} -> ${rootfs_image}"
}

if [ -n "${RSI_IMAGE}" ]; then
  # val.sh runs evaluate.py as root, chowns staged problem directories, and
  # drops privileges via setpriv --no-new-privs to uid 10001 (pdhg-solver).
  register_one "${RSI_TEMPLATE}" "${RSI_IMAGE}" "/workspace" \
    --add-capability SETUID \
    --add-capability SETGID \
    --add-capability CHOWN \
    --add-capability DAC_OVERRIDE \
    --add-capability FOWNER
fi

if [ -n "${MLE_IMAGE}" ]; then
  register_one "${MLE_TEMPLATE}" "${MLE_IMAGE}" "/home" \
    --env COMPETITION_ID=aerial-cactus-identification
fi
