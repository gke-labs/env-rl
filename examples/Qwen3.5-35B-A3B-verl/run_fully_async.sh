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
# Runs in both pods of the standalone Qwen3.5-35B-A3B recipe.
#   ROLE=worker : install, download the model, build the datasets, join the Ray head, block until the head stops Ray.
#   ROLE=head   : install, download the model, build the datasets, probe ate-env-api, start Ray, wait for
#                 the worker node, then train with verl v1 separate_async:
#                 Megatron trainer (TP2 EP8, whole node) + vLLM rollout engines (whole other node),
#                 uni-agent ReAct agent whose tools and reward executor run in Substrate environments.
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [ -f /workspace/cfg/lib.sh ]; then
  # shellcheck disable=SC1091
  source /workspace/cfg/lib.sh
else
  # shellcheck source-path=SCRIPTDIR
  # shellcheck source=../Qwen-common/lib.sh
  source "$SCRIPT_DIR/../Qwen-common/lib.sh"
fi

qwen_init_runtime_env

: "${ROLE:=head}"; : "${NNODES:=2}"; : "${NODE_WAIT_S:=3600}"; : "${RAY_HEAD_HOST:=verl-qwen3p5-35b-swe-head.default.svc}"; : "${RAY_PORT:=6379}"
: "${UNI_AGENT_REF:=174b040}"                                     # uni-agent commit; its verl submodule is the verl pin (3efe38c7)
: "${ATE_ENV_CLIENT_REF:=}"   # optional gke-labs/env-rl git ref; empty installs /workspace/cfg/ate-env-rl.tgz bundled by deploy.sh
: "${MODEL_REVISION:=59d61f3c}"   # Hugging Face commit of MODEL_ID
: "${ENV_PREFIX:=verl-qwen3p5-35b}"
: "${ACTOR_PREFIX:=$ENV_PREFIX}"
: "${MODEL_ID:=Qwen/Qwen3.5-35B-A3B}"
: "${TRAIN_SOURCE:=r2e_gym_easy}"; : "${TRAIN_SPLIT:=train}"; : "${TRAIN_INSTANCES:=192}"; : "${TRAIN_DATASET:=}"
: "${VAL_TASKS:=20}"
: "${TRAIN_BATCH:=16}"; : "${ROLLOUT_N:=8}"; : "${MINI_BATCH:=8}"; : "${SYNC_STEP:=2}"
: "${SESSIONS:=$((TRAIN_BATCH * ROLLOUT_N))}"; : "${SANDBOX_STARTUP_CONCURRENCY:=$SESSIONS}"
: "${GATEWAYS:=2}"; : "${AGENT_WORKERS:=2}"; : "${AGENT_MAX_STEPS:=100}"
: "${TOTAL_STEPS:=12}"
: "${PROMPT_LENGTH:=8192}"; : "${RESPONSE_LENGTH:=32768}"
: "${NNODES_TRAIN:=1}"; : "${NNODES_ROLLOUT:=1}"
: "${TRAIN_TP:=2}"; : "${TRAIN_CP:=1}"; : "${TRAIN_PP:=1}"; : "${TRAIN_EP:=8}"; : "${ROLLOUT_TP:=2}"; : "${ROLLOUT_DP:=1}"; : "${ROLLOUT_EP:=1}"
: "${ROLLOUT_HYBRID_FLAGS:=1}"
: "${ATE_ENV_ENDPOINT:=ate-env-api.ate-env.svc:7777}"; : "${ATE_TEMPLATE:=swe-2c6g}"
: "${RAY_CPUS:=96}"
TRAIN_SEED=""
SANDBOX_START_WAIT_S=""
MAX_MODEL_LEN=$((PROMPT_LENGTH + RESPONSE_LENGTH))

MASK_UNFINISHED_EPISODE=False qwen_check_topology

ALLOW_UNPINNED_CLIENT_FALLBACK=1 qwen_install_base_deps
qwen_verify_imports

CHECK_DISK_SPACE=0 qwen_download_model

# Both pods: uni-agent task runners are Ray tasks and the verl trainer actor is placed by Ray,
# so every node needs the task config, the image digest map, and the datasets at the same paths.
qwen_render_task_config
echo "=== Phase 3 (both pods): datasets ==="
qwen_build_datasets

if [ "$ROLE" = "worker" ]; then
  qwen_ray_worker_join
fi

echo "=== Phase 3 (head): ate-env-api probe ==="
qwen_probe_ate_env "$ATE_ENV_ENDPOINT" "$ATE_TEMPLATE" "$ACTOR_PREFIX"

REPLICATE_DATASETS=0 qwen_ray_head_start_and_wait

echo "=== Phase 5: verl separate_async (Megatron TP$TRAIN_TP CP$TRAIN_CP EP$TRAIN_EP | vLLM TP$ROLLOUT_TP x $((8 / ROLLOUT_TP))) ==="

cd /workspace/results
RAY_EXTRA_OVERRIDES=()
MODEL_EXTRA_OVERRIDES=()
ROLLOUT_EXTRA_OVERRIDES=()
ACTOR_EXTRA_OVERRIDES=()
TRAINER_EXTRA_OVERRIDES=()
UPDATE_WEIGHTS_BUCKET_MB=2048
SESSION_TIMEOUT_S=2400
MASK_UNFINISHED_EPISODE=False
PARAM_OFFLOAD=True
ROLLOUT_GPU_MEM_UTIL=0.8
ROLLOUT_MAX_BATCHED_TOKENS="$MAX_MODEL_LEN"
VAL_BEFORE_TRAIN=True
EXPERIMENT_NAME="qwen3.5-35b-a3b-react-substrate"
qwen_build_common_verl_overrides

DRY_RUN_VERIFY_HYDRA=0 qwen_run_verl_train
