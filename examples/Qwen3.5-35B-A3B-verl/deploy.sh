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
# Deploy / render / follow / tear down the standalone Qwen3.5-35B-A3B SWE recipe.
#
#   ./deploy.sh up             # two-node training run (head + worker Jobs)
#   ./deploy.sh render         # print the rendered manifests (no cluster access)
#   ./deploy.sh logs
#   ./deploy.sh down           # Jobs, Service, ConfigMap and leftover environments
#
# Environment (nothing cluster-specific is baked in):
#   KUBE_CONTEXT      kube context, or PROJECT_ID + ZONE + CLUSTER
#   GPU_POOL          optional node-pool label value for the GPU pods (default: any GPU node)
#   GPU_TOLERATIONS   optional extra NoSchedule taints on GPU nodes, "key=value,key2=value2"
#   GPU_POD_ENV       optional extra env for the GPU pods, "NCCL_SOCKET_IFNAME=eth0"
#   IMAGES_JSON       tag -> digest map from integrations/uni-agent/scripts/resolve_images.sh (default ./images.json)
#   KUBECTL_ATE       kubectl-ate binary; `up`/`down` delete this recipe's leftover environments (actors verl-qwen3p5-35b-*)
#   HF_TOKEN          optional, forwarded to the pods for model/dataset downloads
#   SUBSTRATE_ENV_AUTH_TOKEN  optional bearer token for ate-env-api, forwarded to the pods
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HERE/../.." && pwd)"
# shellcheck source-path=SCRIPTDIR
# shellcheck source=../Qwen-common/lib.sh
source "$HERE/../Qwen-common/lib.sh"

JOB="verl-qwen3p5-35b-swe"
HEAD_SVC="${JOB}-head"
ENV_PREFIX="verl-qwen3p5-35b"
IMAGES_JSON="${IMAGES_JSON:-$HERE/images.json}"
PURGE_ANY_STATE=1

render_job() {
  local head_extra worker_extra
  head_extra=$(cat <<'ENV'
NNODES=2
MODEL_ID=Qwen/Qwen3.5-35B-A3B
TRAIN_SOURCE=r2e_gym_easy
TRAIN_SPLIT=train
TRAIN_INSTANCES=192
VAL_TASKS=20
TRAIN_BATCH=16
ROLLOUT_N=8
MINI_BATCH=8
SYNC_STEP=2
SESSIONS=128
GATEWAYS=2
AGENT_WORKERS=2
TOTAL_STEPS=12
PROMPT_LENGTH=8192
RESPONSE_LENGTH=32768
TRAIN_CP=1
ROLLOUT_TP=2
ATE_TEMPLATE=swe-2c6g
ENV
  )
  worker_extra="MODEL_ID=Qwen/Qwen3.5-35B-A3B"

  JOB="$JOB" \
  HEAD_SVC="$HEAD_SVC" \
  CPU_REQUEST="48" \
  MEM_REQUEST="700Gi" \
  MEM_LIMIT="1200Gi" \
  EPH_REQUEST="300Gi" \
  DSHM_SIZE="128Gi" \
  WORKER_INDEXED="0" \
  PROFILE_CONFIGMAP="" \
  HEAD_EXTRA_ENV="$head_extra" \
  WORKER_EXTRA_ENV="$worker_extra" \
    qwen_render_job
}

up_job() {
  JOB="$JOB" \
  REPO="$REPO" \
  RUN_SCRIPT="$HERE/run_fully_async.sh" \
  IMAGES_JSON="$IMAGES_JSON" \
  GZIP_IMAGES="0" \
  CLIENT_TARBALL_MODE="ate-env-rl" \
    qwen_pack_configmap
  qwen_apply_secrets "$JOB"
  render_job | "${KUBE[@]}" -n default apply -f -
}

case "${1:-up}" in
  render) render_job ;;
  up)     qwen_init_kube_context; qwen_check_substrate "$IMAGES_JSON"; PURGE_ANY_STATE="$PURGE_ANY_STATE" qwen_purge_envs "$ENV_PREFIX"; up_job
          echo "started $JOB; follow with: $0 logs" ;;
  logs)   qwen_init_kube_context; "${KUBE[@]}" -n default logs -f "job/$JOB" ;;
  down)   qwen_init_kube_context; PURGE_ANY_STATE="$PURGE_ANY_STATE" qwen_down "$JOB" "$HEAD_SVC" "$ENV_PREFIX" ;;
  *)      echo "usage: $0 [up|render|logs|down]"; exit 2 ;;
esac
