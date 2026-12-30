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
# Runs in every pod of the profile-driven Qwen3.5-397B-A17B recipe (one head +
# NNODES_TRAIN + NNODES_ROLLOUT - 1 workers). Every knob below is overridable
# from the pod env (deploy.sh ships profiles/<PROFILE>.env as a ConfigMap).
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

: "${ROLE:=head}"; : "${NODE_WAIT_S:=3600}"; : "${RAY_HEAD_HOST:=verl-ray-head.default.svc}"; : "${RAY_PORT:=6379}"
: "${UNI_AGENT_REF:=174b040}"                                     # uni-agent commit; its verl submodule is the verl pin (3efe38c7)
: "${MODEL_ID:=Qwen/Qwen3.5-397B-A17B}"
: "${MODEL_REVISION:=8472618112abcbd45acbcdc58436aff4233c23f7}"   # Hugging Face commit of MODEL_ID; every profile sets its own
: "${NNODES_TRAIN:=8}"; : "${NNODES_ROLLOUT:=8}"; NNODES=$((NNODES_TRAIN + NNODES_ROLLOUT))
: "${TRAIN_SOURCE:=r2e_gym}"; : "${TRAIN_DATASET:=R2E-Gym/R2E-Gym-V1}"; : "${TRAIN_SPLIT:=train}"; : "${TRAIN_SEED:=0}"; : "${TRAIN_INSTANCES:=8101}"
: "${VAL_TASKS:=20}"
: "${TRAIN_BATCH:=32}"; : "${ROLLOUT_N:=8}"; : "${MINI_BATCH:=16}"; : "${SYNC_STEP:=2}"
: "${TOTAL_STEPS:=253}"
: "${SESSIONS:=$((TRAIN_BATCH * ROLLOUT_N))}"; : "${GATEWAYS:=4}"; : "${AGENT_WORKERS:=4}"; : "${AGENT_MAX_STEPS:=150}"
: "${MASK_UNFINISHED_EPISODE:=True}"
: "${PROMPT_LENGTH:=8192}"; : "${RESPONSE_LENGTH:=65536}"
: "${TRAIN_TP:=2}"; : "${TRAIN_CP:=1}"; : "${TRAIN_PP:=8}"; : "${TRAIN_EP:=8}"; : "${PP_EDGE_LAYERS:=}"; : "${PARAM_OFFLOAD:=True}"
: "${ROLLOUT_TP:=8}"; : "${ROLLOUT_DP:=1}"; : "${ROLLOUT_EP:=1}"; : "${ROLLOUT_QUANT:=fp8}"
: "${ROLLOUT_GPU_MEM_UTIL:=0.85}"; : "${ROLLOUT_MAX_BATCHED_TOKENS:=16384}"; : "${ROLLOUT_MAX_NUM_SEQS:=256}"
: "${SANDBOX_STARTUP_CONCURRENCY:=32}"  # job-wide gate on environment start-ups (provider coordinator)
: "${SANDBOX_START_WAIT_S:=1800}"       # how long a session waits for sandbox capacity before failing (provider queueing)
: "${SESSION_TIMEOUT_S:=3600}"          # uni-agent session budget: capacity wait + episode + grading
: "${ROLLOUT_HYBRID_FLAGS:=1}"
: "${ROLLOUT_DISABLE_CUSTOM_ALLREDUCE:=True}"
: "${RAY_CPUS:=64}"
: "${ATE_ENV_ENDPOINT:=ate-env-api.ate-env.svc:7777}"; : "${ATE_TEMPLATE:=swe-1c4g}"; : "${ACTOR_PREFIX:=ua}"
MAX_MODEL_LEN=$((PROMPT_LENGTH + RESPONSE_LENGTH))

qwen_check_topology

ALLOW_UNPINNED_CLIENT_FALLBACK=0 qwen_install_base_deps
qwen_patch_verl_fp8
qwen_patch_verl_fully_masked_and_logger
qwen_patch_verl_long_sequence
qwen_verify_imports

# Head only, before the (long) model pull: prove ate-env-api, the run's actor template,
# and image resolution work with a digest-pinned image the run will actually use.
if [ "$ROLE" = "head" ] && [ "${DRY_RUN:-0}" != "1" ]; then
  echo "=== Phase 1b (head): ate-env-api probe on template $ATE_TEMPLATE ==="
  PROBE_IMAGE=$(gunzip -c /workspace/cfg-images/images.json.gz | python3 -c 'import json, sys; print(next(iter(json.load(sys.stdin).values())))')
  qwen_probe_ate_env "$ATE_ENV_ENDPOINT" "$ATE_TEMPLATE" "$ACTOR_PREFIX" "$PROBE_IMAGE" "$SANDBOX_START_WAIT_S"
fi

CHECK_DISK_SPACE=1 qwen_download_model
qwen_build_fp8_overrides
qwen_build_pp_split_overrides

# Every pod: uni-agent task runners are Ray tasks and run on any node, so every node
# needs the task config and the image digest map at the same paths.
qwen_render_task_config

if [ "${DRY_RUN:-0}" = "1" ]; then
  echo "=== DRY_RUN: compose and validate the verl config (no datasets, no Ray, no GPUs) ==="
  mkdir -p /workspace/data; touch /workspace/data/train.parquet /workspace/data/val.parquet
  ROLE="head"; SKIP_RUNTIME=1
fi
if [ "$ROLE" = "worker" ]; then
  qwen_ray_worker_join
fi

if [ "${SKIP_RUNTIME:-0}" != "1" ]; then
  echo "=== Phase 3 (head): datasets ==="
  qwen_build_datasets
  REPLICATE_DATASETS=1 qwen_ray_head_start_and_wait
fi

echo "=== Phase 5: verl separate_async ==="
: "${LR_WARMUP_STEPS:=10}"
[ "$LR_WARMUP_STEPS" -lt "$TOTAL_STEPS" ] || LR_WARMUP_STEPS=$((TOTAL_STEPS - 1))   # Megatron: warmup < decay steps

cd /workspace/results
RAY_EXTRA_OVERRIDES=(
  "+ray_kwargs.ray_init.runtime_env.env_vars.SANDBOX_STARTUP_TIMEOUT=\"$((SANDBOX_START_WAIT_S + 600))\""
)
MODEL_EXTRA_OVERRIDES=(
  actor_rollout_ref.hybrid_engine=False
  "+actor_rollout_ref.rollout.engine_kwargs.vllm.disable_custom_all_reduce=$ROLLOUT_DISABLE_CUSTOM_ALLREDUCE"
  actor_rollout_ref.model.mtp.enable=False
)
ROLLOUT_EXTRA_OVERRIDES=(
  actor_rollout_ref.rollout.data_parallel_size="$ROLLOUT_DP"
  actor_rollout_ref.rollout.expert_parallel_size="$ROLLOUT_EP"
  actor_rollout_ref.rollout.max_num_seqs="$ROLLOUT_MAX_NUM_SEQS"
)
[ -n "$ROLLOUT_QUANT" ] && ROLLOUT_EXTRA_OVERRIDES+=(actor_rollout_ref.rollout.quantization="$ROLLOUT_QUANT")
ROLLOUT_EXTRA_OVERRIDES+=(${FP8_OVERRIDES[@]+"${FP8_OVERRIDES[@]}"})

ACTOR_EXTRA_OVERRIDES=(
  +actor_rollout_ref.actor.megatron.override_transformer_config.moe_router_dtype=fp32
  +actor_rollout_ref.actor.megatron.override_transformer_config.apply_rope_fusion=False
  ${PP_SPLIT[@]+"${PP_SPLIT[@]}"}
  actor_rollout_ref.actor.optim.lr_warmup_steps="$LR_WARMUP_STEPS"
  actor_rollout_ref.actor.optim.weight_decay=0.1
  actor_rollout_ref.actor.optim.clip_grad=1.0
  actor_rollout_ref.actor.clip_ratio_low=0.2
  actor_rollout_ref.actor.clip_ratio_high=0.28
  actor_rollout_ref.actor.clip_ratio_c=10.0
)
TRAINER_EXTRA_OVERRIDES=(
  trainer.log_val_generations=2
)
UPDATE_WEIGHTS_BUCKET_MB=1024
VAL_BEFORE_TRAIN=False
EXPERIMENT_NAME="$(echo "${MODEL_ID##*/}" | tr '[:upper:]' '[:lower:]')-react-substrate"
qwen_build_common_verl_overrides

DRY_RUN_VERIFY_HYDRA=1 qwen_run_verl_train
