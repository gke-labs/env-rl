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
#
# Deploy / render / follow / tear down the Qwen3.5-397B-A17B SWE recipe.
#
#   ./deploy.sh up                      # 397b-v1: 8 trainer + 8 rollout nodes, Qwen3.5-397B-A17B, 1,024 x 16 per step
#   PROFILE=35b-easy ./deploy.sh up     # 1 + 1 nodes, Qwen3.5-35B-A3B, same code paths (profiles/*.env)
#   ./deploy.sh render                  # print the rendered manifests (no cluster access)
#   ./deploy.sh logs
#   ./deploy.sh down                    # Jobs, Service, ConfigMaps and leftover environments
#
# Environment (nothing cluster-specific is baked in):
#   PROFILE           profiles/<PROFILE>.env shipped to every pod as a ConfigMap (default 397b-v1)
#   PROFILE_FILE      path to a profile outside profiles/ (a copy of one with your own node counts or knobs)
#   JOB_SUFFIX        optional; suffixes the Job, Service, ConfigMap names, labels and environment ids so several
#                     instances can share a namespace (JOB_SUFFIX=a ./deploy.sh up; same value for logs/down)
#   KUBE_CONTEXT      kube context, or PROJECT_ID + ZONE + CLUSTER
#   GPU_POOL          optional node-pool label value for the GPU pods (default: any GPU node)
#   GPU_TOLERATIONS   optional extra NoSchedule taints on GPU nodes, "key=value,key2=value2"
#   GPU_POD_ENV       optional extra env for the GPU pods, "NCCL_SOCKET_IFNAME=eth0,GLOO_SOCKET_IFNAME=eth0"
#   IMAGES_JSON       tag -> digest map from integrations/uni-agent/scripts/resolve_images.sh (default ./images.json)
#   KUBECTL_ATE       kubectl-ate binary; `up`/`down` delete leftover environments (actors ua-*)
#   HF_TOKEN          optional, forwarded to the pods for model/dataset downloads
#   SUBSTRATE_ENV_AUTH_TOKEN  optional bearer token for ate-env-api, forwarded to the pods (probe, provider in every Ray worker)
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HERE/../.." && pwd)"
# shellcheck source-path=SCRIPTDIR
# shellcheck source=../Qwen-common/lib.sh
source "$HERE/../Qwen-common/lib.sh"

if [ -n "${JOB_SUFFIX:-}" ]; then
  if [[ "$JOB_SUFFIX" == *$'\n'* ]] || [[ ! "$JOB_SUFFIX" =~ ^[a-z0-9]([a-z0-9-]*[a-z0-9])?$ ]]; then
    echo "invalid JOB_SUFFIX: must match ^[a-z0-9]([a-z0-9-]*[a-z0-9])?$" >&2
    exit 2
  fi
fi

PROFILE="${PROFILE:-397b-v1}"
PROFILE_FILE="${PROFILE_FILE:-$HERE/profiles/$PROFILE.env}"
[ -f "$PROFILE_FILE" ] || { echo "no profile at $PROFILE_FILE (PROFILE=$PROFILE)"; exit 2; }
JOB="verl-qwen3p5-397b-swe${JOB_SUFFIX:+-$JOB_SUFFIX}"
HEAD_SVC="verl-ray-head${JOB_SUFFIX:+-$JOB_SUFFIX}"
ACTOR_PREFIX="ua${JOB_SUFFIX:+-$JOB_SUFFIX}"
IMAGES_JSON="${IMAGES_JSON:-$HERE/images.json}"

render_job() {
  local nnodes_train nnodes_rollout mem eph head_extra worker_extra
  nnodes_train=$(qwen_profile_get "$PROFILE_FILE" NNODES_TRAIN)
  nnodes_rollout=$(qwen_profile_get "$PROFILE_FILE" NNODES_ROLLOUT)
  mem=$(qwen_profile_get "$PROFILE_FILE" MEM_REQUEST)
  eph=$(qwen_profile_get "$PROFILE_FILE" EPH_REQUEST)
  [ -n "$nnodes_train" ] && [ -n "$nnodes_rollout" ] && [ -n "$mem" ] && [ -n "$eph" ] || {
    echo "$PROFILE_FILE must set NNODES_TRAIN, NNODES_ROLLOUT, MEM_REQUEST, EPH_REQUEST"
    exit 2
  }
  if [[ ! "$nnodes_train" =~ ^[1-9][0-9]*$ ]] || [[ ! "$nnodes_rollout" =~ ^[1-9][0-9]*$ ]]; then
    echo "$PROFILE_FILE: NNODES_TRAIN and NNODES_ROLLOUT must be positive integers" >&2
    exit 2
  fi
  head_extra="ACTOR_PREFIX=${ACTOR_PREFIX}"
  worker_extra=$(printf 'ATE_ENV_ENDPOINT=ate-env-api.ate-env.svc:7777\nACTOR_PREFIX=%s' "$ACTOR_PREFIX")

  local profile_cm="${JOB}-profile"
  JOB="$JOB" \
  HEAD_SVC="$HEAD_SVC" \
  CPU_REQUEST="64" \
  MEM_REQUEST="$mem" \
  MEM_LIMIT="" \
  EPH_REQUEST="$eph" \
  DSHM_SIZE="256Gi" \
  WORKER_INDEXED="1" \
  WORKER_REPLICAS="$((nnodes_train + nnodes_rollout - 1))" \
  PROFILE_CONFIGMAP="$profile_cm" \
  HEAD_EXTRA_ENV="$head_extra" \
  WORKER_EXTRA_ENV="$worker_extra" \
    qwen_render_job
}

up_job() (
  local tmp; tmp=$(mktemp -d)
  trap 'rm -rf "$tmp"' EXIT
  JOB="$JOB" \
  REPO="$REPO" \
  RUN_SCRIPT="$HERE/run_fully_async.sh" \
  IMAGES_JSON="$IMAGES_JSON" \
  GZIP_IMAGES="1" \
  CLIENT_TARBALL_MODE="ate-client" \
    qwen_pack_configmap
  qwen_profile_env "$PROFILE_FILE" > "$tmp/profile.env"
  "${KUBE[@]}" -n default create configmap "$JOB-profile" --from-env-file="$tmp/profile.env" \
    --dry-run=client -o yaml | "${KUBE[@]}" -n default apply -f -
  qwen_apply_secrets "$JOB"
  render_job | "${KUBE[@]}" -n default apply -f -
)

case "${1:-up}" in
  render) render_job ;;
  up)     qwen_init_kube_context; qwen_check_substrate "$IMAGES_JSON"; PURGE_ANY_STATE=0 qwen_purge_envs "$ACTOR_PREFIX"; up_job
          echo "started $JOB (profile $PROFILE: $(qwen_profile_get "$PROFILE_FILE" MODEL_ID), $(qwen_profile_get "$PROFILE_FILE" NNODES_TRAIN) trainer + $(qwen_profile_get "$PROFILE_FILE" NNODES_ROLLOUT) rollout nodes); follow with: $0 logs" ;;
  logs)   qwen_init_kube_context; "${KUBE[@]}" -n default logs -f "job/$JOB" ;;
  down)   qwen_init_kube_context; PURGE_ANY_STATE=0 qwen_down "$JOB" "$HEAD_SVC" "$ACTOR_PREFIX" "${JOB}-profile" ;;
  *)      echo "usage: [PROFILE=35b-easy|35b-v1|397b-smoke|397b-easy|397b-v1] [JOB_SUFFIX=x] $0 [up|render|logs|down]"; exit 2 ;;
esac
