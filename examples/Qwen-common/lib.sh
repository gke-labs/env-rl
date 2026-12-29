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
# Shared deploy and in-pod runtime library for the Qwen3.5 agentic GRPO recipes
# (examples/Qwen3.5-35B-A3B-verl and examples/Qwen3.5-397B-A17B-verl).
# Sourced locally by each recipe's deploy.sh and inside cluster pods from
# /workspace/cfg/lib.sh (bundled into the Job ConfigMap by qwen_pack_configmap).

# -----------------------------------------------------------------------------
# Deploy-time helpers (run on the operator machine)
# -----------------------------------------------------------------------------

qwen_common_dir() {
  cd "$(dirname "${BASH_SOURCE[0]}")" && pwd
}

qwen_init_kube_context() {
  if [ -z "${KUBE_CONTEXT:-}" ]; then
    : "${PROJECT_ID:?set KUBE_CONTEXT, or PROJECT_ID+ZONE+CLUSTER}"
    : "${ZONE:?set ZONE}"
    : "${CLUSTER:?set CLUSTER}"
    KUBE_CONTEXT="gke_${PROJECT_ID}_${ZONE}_${CLUSTER}"
  fi
  export KUBE_CONTEXT
  KUBE=(kubectl --context="$KUBE_CONTEXT")
}

# Strip inline comments and blank lines from a profile .env file
# (kubectl --from-env-file otherwise keeps inline comments in the value).
qwen_profile_env() {
  local profile_file="$1"
  sed -E -e 's/[[:space:]]+#.*$//' -e '/^[[:space:]]*(#|$)/d' "$profile_file"
}

qwen_profile_get() {
  local profile_file="$1" key="$2"
  qwen_profile_env "$profile_file" | sed -n "s/^${key}=//p" | tail -1
}

qwen_check_substrate() {
  local images_json="$1"
  "${KUBE[@]}" -n ate-env get deploy ate-env-api >/dev/null 2>&1 || {
    echo "ate-env-api not found in namespace ate-env: install Substrate + ate-env first (top-level README, Quickstart)"
    exit 1
  }
  "${KUBE[@]}" -n ate-env rollout status deploy/ate-env-api --timeout=120s
  [ -s "$images_json" ] || {
    echo "missing $images_json: run uni_agent_substrate.datasets --images-out and integrations/uni-agent/scripts/resolve_images.sh first"
    exit 1
  }
}

# Purge leftover environments owned by one recipe instance (sessions
# <prefix>-<12 hex> and probes <prefix>-probe-<8 hex>), skipping actors
# already in ACTOR_STATE_DELETING.
# Optional env:
#   PURGE_ANY_STATE=1  pass --any-state to kubectl-ate delete actor (legacy 35B Substrate pin)
#   PURGE_PARALLEL=16  max parallel delete calls (default 16)
qwen_purge_envs() {
  local prefix="$1"
  local parallel="${PURGE_PARALLEL:-16}"
  if [ -z "${KUBECTL_ATE:-}" ]; then
    echo "note: set KUBECTL_ATE=<path to kubectl-ate> to delete leftover ${prefix}-* environments in atespace ate-env"
    return 0
  fi
  local actors
  actors=$("$KUBECTL_ATE" --context "$KUBE_CONTEXT" get actors -a ate-env 2>/dev/null \
    | awk -v p="$prefix" 'NR>1 && $4 != "ACTOR_STATE_DELETING" && index($2, p "-") == 1 && substr($2, length(p) + 2) ~ /^(probe-[0-9a-f]{8}|[0-9a-f]{12})$/ {print $2}' || true)
  [ -n "$actors" ] || return 0
  local extra_flags=()
  if [ "${PURGE_ANY_STATE:-0}" = "1" ]; then
    extra_flags=(--any-state)
  fi
  printf '%s\n' "$actors" \
    | tr '\n' '\0' \
    | xargs -0 -P "$parallel" -n 1 "$KUBECTL_ATE" --context "$KUBE_CONTEXT" delete actor -a ate-env ${extra_flags[@]+"${extra_flags[@]}"} >/dev/null 2>&1 || true
}

# Render examples/Qwen-common/job-fully-async.yaml.tmpl with YAML-safe quoting.
# Expects env vars:
#   JOB, HEAD_SVC, CPU_REQUEST, MEM_REQUEST, EPH_REQUEST, DSHM_SIZE
# Optional env vars:
#   MEM_LIMIT, WORKER_INDEXED (0|1), WORKER_REPLICAS, PROFILE_CONFIGMAP,
#   GPU_POOL, GPU_TOLERATIONS ("k=v,k2=v2"), GPU_POD_ENV ("K=V,K2=V2"),
#   HEAD_EXTRA_ENV (newline-separated "K=V"), WORKER_EXTRA_ENV (newline-separated "K=V"),
#   JOB_TEMPLATE (defaults to <common_dir>/job-fully-async.yaml.tmpl)
qwen_render_job() {
  local tmpl="${JOB_TEMPLATE:-$(qwen_common_dir)/job-fully-async.yaml.tmpl}"
  python3 - "$tmpl" <<'PY'
import json
import os
import pathlib
import re
import sys

tmpl_path = pathlib.Path(sys.argv[1])
text = tmpl_path.read_text(encoding="utf-8")


def yq(val: str) -> str:
    """Return a YAML 1.2 double-quoted scalar."""
    return json.dumps(val, ensure_ascii=False)


def parse_kv_csv(raw: str, var_name: str) -> list[tuple[str, str]]:
    pairs: list[tuple[str, str]] = []
    for item in raw.split(","):
        if not item.strip():
            continue
        if "=" not in item:
            raise SystemExit(f"{var_name}: entry {item!r} must be KEY=VALUE")
        k, v = item.split("=", 1)
        k = k.strip()
        if not k:
            raise SystemExit(f"{var_name}: empty key in {item!r}")
        pairs.append((k, v))
    return pairs


def parse_kv_lines(raw: str, var_name: str) -> list[tuple[str, str]]:
    pairs: list[tuple[str, str]] = []
    for line in raw.splitlines():
        if not line:
            continue
        if "=" not in line:
            raise SystemExit(f"{var_name}: line {line!r} must be KEY=VALUE")
        k, v = line.split("=", 1)
        if not k:
            raise SystemExit(f"{var_name}: empty key in {line!r}")
        pairs.append((k, v))
    return pairs


job = os.environ["JOB"]
head_svc = os.environ["HEAD_SVC"]
cpu_req = os.environ["CPU_REQUEST"]
mem_req = os.environ["MEM_REQUEST"]
eph_req = os.environ["EPH_REQUEST"]
dshm_size = os.environ["DSHM_SIZE"]
mem_limit = os.environ.get("MEM_LIMIT", "")
worker_indexed = os.environ.get("WORKER_INDEXED", "0") == "1"
profile_cm = os.environ.get("PROFILE_CONFIGMAP", "")
gpu_pool = os.environ.get("GPU_POOL", "")
gpu_tolerations = os.environ.get("GPU_TOLERATIONS", "")
gpu_pod_env = os.environ.get("GPU_POD_ENV", "")
head_extra_raw = os.environ.get("HEAD_EXTRA_ENV", "")
worker_extra_raw = os.environ.get("WORKER_EXTRA_ENV", "")

node_selector = f"cloud.google.com/gke-nodepool: {yq(gpu_pool)}" if gpu_pool else ""

tol_lines = [
    f"      - {{key: {yq(k)}, operator: Equal, value: {yq(v)}, effect: NoSchedule}}"
    for k, v in parse_kv_csv(gpu_tolerations, "GPU_TOLERATIONS")
]
gpu_env_lines = [
    f"        - {{name: {yq(k)}, value: {yq(v)}}}"
    for k, v in parse_kv_csv(gpu_pod_env, "GPU_POD_ENV")
]
head_extra_lines = [
    f"        - {{name: {yq(k)}, value: {yq(v)}}}"
    for k, v in parse_kv_lines(head_extra_raw, "HEAD_EXTRA_ENV")
]
worker_extra_lines = [
    f"        - {{name: {yq(k)}, value: {yq(v)}}}"
    for k, v in parse_kv_lines(worker_extra_raw, "WORKER_EXTRA_ENV")
]

profile_env_from = ""
if profile_cm:
    profile_env_from = (
        "        envFrom:\n"
        f"        - configMapRef: {{name: {yq(profile_cm)}}}"
    )

worker_indexed_spec = ""
if worker_indexed:
    replicas_raw = os.environ.get("WORKER_REPLICAS", "")
    try:
        replicas = int(replicas_raw)
    except ValueError as exc:
        raise SystemExit(f"WORKER_REPLICAS must be a positive integer, got {replicas_raw!r}") from exc
    if replicas < 1:
        raise SystemExit(f"WORKER_REPLICAS must be >= 1, got {replicas}")
    worker_indexed_spec = (
        "  completionMode: Indexed\n"
        f"  completions: {replicas}\n"
        f"  parallelism: {replicas}"
    )

resource_limits = (
    f"memory: {yq(mem_limit)}, nvidia.com/gpu: 8" if mem_limit else "nvidia.com/gpu: 8"
)

line_blocks = {
    "__GPU_EXTRA_TOLERATIONS__": "\n".join(tol_lines),
    "__PROFILE_ENV_FROM__": profile_env_from,
    "__HEAD_EXTRA_ENV__": "\n".join(head_extra_lines),
    "__WORKER_EXTRA_ENV__": "\n".join(worker_extra_lines),
    "__GPU_EXTRA_ENV__": "\n".join(gpu_env_lines),
    "__WORKER_INDEXED_SPEC__": worker_indexed_spec,
}

inline_subs = {
    "__HEAD_SVC__": yq(head_svc),
    "__JOB__": yq(job),
    "__JOB_WORKER__": yq(f"{job}-worker"),
    "__JOB_IMAGES_CM__": yq(f"{job}-images"),
    "__JOB_HF_SECRET__": yq(f"{job}-hf-token"),
    "__JOB_SUBSTRATE_SECRET__": yq(f"{job}-substrate-token"),
    "__RAY_HEAD_HOST__": yq(f"{head_svc}.default.svc"),
    "__GPU_NODE_SELECTOR__": node_selector,
    "__CPU_REQUEST__": yq(cpu_req),
    "__MEM_REQUEST__": yq(mem_req),
    "__EPH_REQUEST__": yq(eph_req),
    "__RESOURCE_LIMITS__": resource_limits,
    "__DSHM_SIZE__": yq(dshm_size),
}
inline_re = re.compile("|".join(re.escape(k) for k in inline_subs))

out_lines: list[str] = []
for line in text.splitlines():
    if line in line_blocks:
        block = line_blocks[line]
        if block:
            out_lines.append(block)
        continue
    out_lines.append(inline_re.sub(lambda m: inline_subs[m.group(0)], line))

sys.stdout.write("\n".join(out_lines) + "\n")
PY
}

# Package the Job ConfigMap: run_fully_async.sh, shared lib.sh, task_config.yaml,
# images.json (or gzipped images.json.gz), uni-agent-substrate.tgz (build inputs
# only, no tests/), ate-env-rl client tarball (build inputs only, no tests/),
# and offline-exclusions.txt. Always uses server-side apply so the ConfigMap is
# not capped by kubectl's 256 KiB last-applied-configuration annotation.
# Expects env vars:
#   JOB, REPO, RUN_SCRIPT, IMAGES_JSON
# Optional env vars:
#   GZIP_IMAGES (0|1, default 0)
#   CLIENT_TARBALL_MODE ("ate-env-rl" | "ate-client", default "ate-env-rl")
qwen_pack_configmap() (
  local common_dir; common_dir="$(qwen_common_dir)"
  local tmp; tmp=$(mktemp -d)
  trap 'rm -rf "$tmp"' EXIT
  tar --exclude='__pycache__' --exclude='*.pyc' --exclude='*.egg-info' \
    -C "$REPO/integrations" -czf "$tmp/uni-agent-substrate.tgz" \
    uni-agent/pyproject.toml uni-agent/README.md uni-agent/src
  local client_flag
  if [ "${CLIENT_TARBALL_MODE:-ate-env-rl}" = "ate-client" ]; then
    tar --exclude='__pycache__' --exclude='*.pyc' --exclude='*.egg-info' \
      -C "$REPO/clients" -czf "$tmp/ate-client.tgz" \
      python/pyproject.toml python/README.md python/src
    client_flag="--from-file=ate-client.tgz=$tmp/ate-client.tgz"
  else
    tar --exclude='__pycache__' --exclude='*.pyc' --exclude='*.egg-info' \
      -C "$REPO/clients/python" -czf "$tmp/ate-env-rl.tgz" \
      pyproject.toml README.md src
    client_flag="--from-file=ate-env-rl.tgz=$tmp/ate-env-rl.tgz"
  fi
  local images_flag
  if [ "${GZIP_IMAGES:-0}" = "1" ]; then
    gzip -9 -c "$IMAGES_JSON" > "$tmp/images.json.gz"
    images_flag="--from-file=images.json.gz=$tmp/images.json.gz"
  else
    images_flag="--from-file=images.json=$IMAGES_JSON"
  fi
  "${KUBE[@]}" -n default create configmap "$JOB" \
      --from-file=run_fully_async.sh="$RUN_SCRIPT" \
      --from-file=lib.sh="$common_dir/lib.sh" \
      --from-file=task_config.yaml="$common_dir/task_config.yaml.tmpl" \
      --from-file=uni-agent-substrate.tgz="$tmp/uni-agent-substrate.tgz" \
      "$client_flag" \
      --from-file=offline-exclusions.txt="$REPO/benchmarking/swebench/offline-exclusions.txt" \
      --dry-run=client -o yaml | "${KUBE[@]}" -n default apply --server-side --force-conflicts -f -
  # Keep images.json(.gz) in a dedicated ConfigMap so large 8k+ image maps never
  # push the scripts+tarballs ConfigMap past Kubernetes' 1 MiB raw limit.
  "${KUBE[@]}" -n default create configmap "${JOB}-images" \
      "$images_flag" \
      --dry-run=client -o yaml | "${KUBE[@]}" -n default apply --server-side --force-conflicts -f -
)

# Secrets fed through stdin (not visible in ps), named after the Job so
# instances do not share them and `down` can remove them.
qwen_apply_secrets() {
  local job="$1"
  if [ -n "${HF_TOKEN:-}" ]; then
    printf '%s' "$HF_TOKEN" | "${KUBE[@]}" -n default create secret generic "$job-hf-token" \
      --from-file=token=/dev/stdin --dry-run=client -o yaml | "${KUBE[@]}" -n default apply -f -
  fi
  if [ -n "${SUBSTRATE_ENV_AUTH_TOKEN:-}" ]; then
    printf '%s' "$SUBSTRATE_ENV_AUTH_TOKEN" | "${KUBE[@]}" -n default create secret generic "$job-substrate-token" \
      --from-file=token=/dev/stdin --dry-run=client -o yaml | "${KUBE[@]}" -n default apply -f -
  fi
}

qwen_down() {
  local job="$1" head_svc="$2" actor_prefix="$3" profile_cm="${4:-}"
  "${KUBE[@]}" -n default delete job "$job" "$job-worker" --ignore-not-found --wait=true
  "${KUBE[@]}" -n default delete service "$head_svc" --ignore-not-found
  local cms=("$job" "${job}-images")
  [ -n "$profile_cm" ] && cms+=("$profile_cm")
  "${KUBE[@]}" -n default delete configmap "${cms[@]}" --ignore-not-found
  "${KUBE[@]}" -n default delete secret "$job-hf-token" "$job-substrate-token" --ignore-not-found
  qwen_purge_envs "$actor_prefix"
}

# -----------------------------------------------------------------------------
# In-pod runtime helpers (sourced from /workspace/cfg/lib.sh)
# -----------------------------------------------------------------------------

qwen_init_runtime_env() {
  export PYTHONUNBUFFERED=1 HF_HOME=/workspace/hf HF_HUB_ENABLE_HF_TRANSFER=1 \
         CUDA_DEVICE_MAX_CONNECTIONS=1 VLLM_USE_V1=1 VLLM_ALLREDUCE_USE_SYMM_MEM=0 \
         VLLM_DISABLE_COMPILE_CACHE=1 TORCH_NCCL_AVOID_RECORD_STREAMS=1 HYDRA_FULL_ERROR=1
  mkdir -p /workspace/results /workspace/agent /workspace/data
  cd /workspace/results   # neutral cwd: the image's working directory holds a docker/ folder that shadows the docker package
}

# Quiet pip install; prints the full log only on failure.
qwen_pipq() {
  local log; log=$(mktemp)
  if pip install -q "$@" >"$log" 2>&1; then
    tail -1 "$log"
    rm -f "$log"
  else
    cat "$log"
    rm -f "$log"
    echo "pip install failed: $*"
    exit 3
  fi
}

# Validate training/rollout topology and sizing constraints before installing.
qwen_check_topology() {
  local nnodes_train="${NNODES_TRAIN:-1}"
  local nnodes_rollout="${NNODES_ROLLOUT:-1}"
  local train_pp="${TRAIN_PP:-1}"
  local rollout_dp="${ROLLOUT_DP:-1}"
  local rollout_ep="${ROLLOUT_EP:-1}"
  local mask_unfinished="${MASK_UNFINISHED_EPISODE:-False}"

  echo "=== Phase 0: topology checks (train ${nnodes_train}x8 TP${TRAIN_TP} CP${TRAIN_CP} PP${train_pp} EP${TRAIN_EP} | rollout ${nnodes_rollout}x8 TP${ROLLOUT_TP} DP${rollout_dp} EP${rollout_ep} ${ROLLOUT_QUANT:-bf16}) ==="
  [ $((SYNC_STEP * MINI_BATCH)) -eq "$TRAIN_BATCH" ] || { echo "TRAIN_BATCH must equal SYNC_STEP * MINI_BATCH"; exit 2; }
  [ "$mask_unfinished" = True ] || [ "$mask_unfinished" = False ] || { echo "MASK_UNFINISHED_EPISODE must be True or False"; exit 2; }
  [ $((TRAIN_TP * TRAIN_CP)) -le 8 ] && [ $((8 % (TRAIN_TP * TRAIN_CP))) -eq 0 ] || {
    echo "TRAIN_TP*TRAIN_CP must divide the 8 GPUs of one node (no RDMA: TP/CP stay inside a node)"; exit 2
  }
  [ $(((nnodes_train * 8) % train_pp)) -eq 0 ] || { echo "NNODES_TRAIN*8 must be divisible by TRAIN_PP"; exit 2; }
  local gpus_per_stage=$((nnodes_train * 8 / train_pp))
  [ $((gpus_per_stage % (TRAIN_TP * TRAIN_CP))) -eq 0 ] && [ $((gpus_per_stage % TRAIN_EP)) -eq 0 ] && [ "$TRAIN_EP" -le 8 ] || {
    echo "each pipeline stage has $gpus_per_stage GPUs: it must be a multiple of TRAIN_TP*TRAIN_CP and of TRAIN_EP (EP <= 8 keeps expert all-to-all inside a node)"; exit 2
  }
  local rollout_world=$((ROLLOUT_TP * rollout_dp))
  { [ "$rollout_world" -le 8 ] && [ $((8 % rollout_world)) -eq 0 ]; } || [ $((rollout_world % 8)) -eq 0 ] || {
    echo "ROLLOUT_TP*ROLLOUT_DP must divide 8 or be a multiple of 8"; exit 2
  }
  [ $(((nnodes_rollout * 8) % rollout_world)) -eq 0 ] || { echo "NNODES_ROLLOUT*8 must be divisible by ROLLOUT_TP*ROLLOUT_DP"; exit 2; }
  [ "$rollout_ep" -eq 1 ] || [ "$rollout_ep" -eq "$rollout_world" ] || { echo "ROLLOUT_EP must be 1 or ROLLOUT_TP*ROLLOUT_DP (verl constraint)"; exit 2; }
  local replicas=$((nnodes_rollout * 8 / rollout_world))
  if [ -n "${SANDBOX_START_WAIT_S:-}" ]; then
    echo "pipeline stages: $train_pp x $gpus_per_stage GPUs; vLLM replicas: $replicas x $rollout_world GPUs; sessions: $SESSIONS ($((SESSIONS / replicas)) per replica; beyond sandbox-pool capacity they queue up to ${SANDBOX_START_WAIT_S}s)"
  else
    echo "pipeline stages: $train_pp x $gpus_per_stage GPUs; vLLM replicas: $replicas x $rollout_world GPUs; sessions: $SESSIONS ($((SESSIONS / replicas)) per replica)"
  fi
  if [ -n "${ROLLOUT_MAX_NUM_SEQS:-}" ] && [ "$SESSIONS" -gt $((2 * replicas * ROLLOUT_MAX_NUM_SEQS)) ]; then
    echo "WARNING: SESSIONS=$SESSIONS is above 2 x $replicas replicas x ROLLOUT_MAX_NUM_SEQS=$ROLLOUT_MAX_NUM_SEQS: sessions vLLM cannot hold wait inside it with a sandbox open and can hit SESSION_TIMEOUT_S (README: Operating at scale)"
  fi
}

qwen_install_base_deps() {
  echo "=== Phase 1: install (uni-agent@$UNI_AGENT_REF + its verl submodule, Substrate client + provider) ==="
  pip freeze 2>/dev/null | grep -iE '^(torch|torchvision|torchaudio|numpy|vllm|transformers|ray|megatron|triton|flash[-_]attn|transformer[-_]engine|nvidia-|cuda-)' > /workspace/pins.txt || true
  git clone -q --filter=blob:none https://github.com/verl-project/uni-agent /workspace/uni-agent
  ( cd /workspace/uni-agent && git checkout -q "$UNI_AGENT_REF" && git submodule update --init --depth 1 verl 2>&1 | tail -1 && echo "verl submodule: $(git -C verl rev-parse --short HEAD)" )
  qwen_pipq --no-deps -e /workspace/uni-agent/verl
  # Versions are the ones that resolved against this image's own wheels (torch 2.11, vllm 0.24.0, transformers 5.5.3,
  # numpy 1.26) in the validated runs; bump them with the image.
  qwen_pipq -c /workspace/pins.txt --ignore-requires-python -e /workspace/uni-agent \
    pydantic==2.13.4 openai==2.47.0 pyyaml==6.0.3 httpx==0.28.1 jsonschema==4.26.0 fastapi==0.136.3
  qwen_pipq -c /workspace/pins.txt flash-linear-attention==0.5.2 cupy-cuda12x==13.6.0 datasets==5.0.0 pyarrow==25.0.0
  # nvidia-modelopt (imported by the image's Megatron-Bridge) and swebench pull dependency trees that a
  # full resolve would break the image over (it uninstalls pinned wheels): install them without deps,
  # then their leaf dependencies under the image's pins.
  qwen_pipq --no-deps nvidia-modelopt==0.47.0 "swebench==4.1.0"
  qwen_pipq -c /workspace/pins.txt pulp==4.2.0 scipy==1.17.1 docker==7.2.0 beautifulsoup4==4.15.0 ghapi==2.1.4 \
    unidiff==1.0.1 tenacity==9.2.1 gitpython==3.2.1 chardet==7.7.0 python-dotenv==1.2.4 rich==15.0.0 modal==1.6.2
  python3 - <<'PY'
import importlib, subprocess, sys, traceback
PIP = {"modelopt": "nvidia-modelopt", "fla": "flash-linear-attention", "cupy": "cupy-cuda12x", "yaml": "pyyaml", "PIL": "pillow",
       "sklearn": "scikit-learn", "bs4": "beautifulsoup4", "git": "gitpython", "dotenv": "python-dotenv", "dateutil": "python-dateutil"}
for mod in ("megatron.bridge.models.conversion.auto_bridge", "swebench.harness.grading", "swebench.harness.test_spec.python",
            "fla", "cupy", "uni_agent.agents.react.agent", "verl.trainer.main_ppo"):
    tried = set()
    while True:
        try:
            importlib.import_module(mod); print("import ok:", mod, flush=True); break
        except ModuleNotFoundError as e:
            missing = (e.name or "").split(".")[0]
            pkg = PIP.get(missing, missing)
            if not missing or missing == mod.split(".")[0] or pkg in tried:
                traceback.print_exc(); raise SystemExit(f"cannot satisfy imports for {mod} (missing {missing!r})")
            tried.add(pkg); print(f"{mod}: installing missing leaf {pkg}", flush=True)
            subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "-c", "/workspace/pins.txt", pkg])
PY
  qwen_install_bundled_clients
}

qwen_install_bundled_clients() {
  local cfg_dir="${QWEN_CFG_DIR:-/workspace/cfg}"
  local agent_dir="${QWEN_AGENT_DIR:-/workspace/agent}"
  local client_dir="${QWEN_CLIENT_DIR:-/workspace/ate-client}"
  local site_packages="${QWEN_SITE_PACKAGES:-$(python3 -c 'import site; print(site.getsitepackages()[0])')}"
  if [ -n "${ATE_ENV_CLIENT_REF:-}" ]; then
    qwen_pipq "git+https://github.com/gke-labs/env-rl.git@${ATE_ENV_CLIENT_REF}#subdirectory=clients/python"
  elif [ -f "$cfg_dir/ate-env-rl.tgz" ]; then
    mkdir -p "$agent_dir/ate-env-rl"
    tar -C "$agent_dir/ate-env-rl" -xzf "$cfg_dir/ate-env-rl.tgz"
    qwen_pipq "$agent_dir/ate-env-rl"
  elif [ -f "$cfg_dir/ate-client.tgz" ]; then
    mkdir -p "$client_dir"
    tar -C "$client_dir" -xzf "$cfg_dir/ate-client.tgz"
    qwen_pipq "$client_dir/python"
  elif [ "${ALLOW_UNPINNED_CLIENT_FALLBACK:-0}" = "1" ]; then
    qwen_pipq "git+https://github.com/gke-labs/env-rl.git@main#subdirectory=clients/python"
  else
    echo "missing bundled ate-env-rl client tarball in $cfg_dir (expected ate-env-rl.tgz or ate-client.tgz)" >&2
    return 1
  fi
  mkdir -p "$agent_dir"
  tar -C "$agent_dir" -xzf "$cfg_dir/uni-agent-substrate.tgz"
  qwen_pipq --no-deps -e "$agent_dir/uni-agent"
  echo "import uni_agent_substrate._register" > "$site_packages/uni_agent_substrate.pth"
}

qwen_patch_verl_fp8() {
  [ -n "${ROLLOUT_QUANT:-}" ] || return 0
  # verl's online FP8 rollout setup reads hf_config.num_hidden_layers, which Qwen3.5's nested config only
  # exposes under text_config. Guarded fixes against the pinned verl commit; fail loudly if a line moved.
  python3 - <<'PY'
import pathlib
f = pathlib.Path("/workspace/uni-agent/verl/verl/workers/rollout/vllm_rollout/vllm_async_server.py")
s = f.read_text()
old = 'range(self.model_config.hf_config.num_hidden_layers)'
new = 'range(getattr(self.model_config.hf_config, "text_config", self.model_config.hf_config).num_hidden_layers)'
if new in s:
    print("FP8 layer-count lookup already patched")
elif old in s:
    f.write_text(s.replace(old, new, 1))
    print("patched FP8 layer-count lookup for nested (text_config) model configs")
else:
    raise SystemExit("verl FP8 setup changed; refusing to patch " + str(f))

f = pathlib.Path("/workspace/uni-agent/verl/verl/utils/vllm/vllm_quant_utils.py")
s = f.read_text()
anchor = "def get_module_from_param_name(model, name: str):\n"
fix = anchor + ('    mapper = getattr(model, "hf_to_vllm_mapper", None)\n'
                '    if mapper is not None:\n'
                '        name = mapper._map_name(name) or name\n')
if fix in s:
    print("FP8 module lookup already mapper-aware")
elif anchor in s:
    s = s.replace(anchor, fix, 1)
    print("patched FP8 module lookup to use vLLM's hf_to_vllm_mapper")
else:
    raise SystemExit("verl FP8 module lookup changed; refusing to patch " + str(f))

call = ("            param_lp, param_scale = scaled_fp8_blockwise(\n"
        "                v.to(dtype),\n"
        "                weight_block_size=quant_config.weight_block_size,\n"
        "            )\n")
fused = ('            if v.dim() == 3 and k.rsplit(".", 1)[-1] in ("gate_up_proj", "down_proj"):\n'
         '                base, proj = k.rsplit(".", 1)\n'
         '                for e in range(v.shape[0]):\n'
         '                    slices = {"down_proj": v[e]} if proj == "down_proj" else dict(zip(("gate_proj", "up_proj"), v[e].chunk(2, dim=0)))\n'
         '                    for sub, w in slices.items():\n'
         '                        lp, sc = scaled_fp8_blockwise(w.to(dtype).contiguous(), weight_block_size=quant_config.weight_block_size)\n'
         '                        yield (f"{base}.{e}.{sub}.weight", lp)\n'
         '                        yield (f"{base}.{e}.{sub}.weight_scale_inv", sc.squeeze(-1))\n'
         '                del v\n'
         '                continue\n') + call
if fused in s:
    print("FP8 quantizer already splits fused experts")
elif s.count(call) == 1:
    s = s.replace(call, fused, 1)
    print("patched FP8 quantizer to split fused expert tensors per expert")
else:
    raise SystemExit("verl FP8 quantizer changed; refusing to patch " + str(f))
f.write_text(s)
PY
}

qwen_patch_verl_fully_masked_and_logger() {
  python3 - <<'PY'
import pathlib
f = pathlib.Path("/workspace/uni-agent/verl/verl/trainer/ppo/rollout_corr_helper.py"); s = f.read_text()
old = ('    # Validate input masks\n    if not response_mask.any():\n'
       '        raise ValueError("response_mask must contain at least one valid token (1).")\n')
new = ('    # Validate input masks\n    if not response_mask.any():\n'
       '        print("WARNING: rollout correction skipped: no valid response token in this batch (all samples loss-masked)")\n'
       '        return None, response_mask, {"rollout_corr/fully_masked_batch": 1.0}\n')
if new in s: print("verl rollout correction already tolerates fully-masked batches")
elif s.count(old) == 1: f.write_text(s.replace(old, new)); print("patched verl rollout correction to skip fully-masked batches")
else: raise SystemExit("verl rollout correction changed; refusing to patch " + str(f))
f = pathlib.Path("/workspace/uni-agent/verl/verl/workers/engine/megatron/transformer_impl.py"); s = f.read_text()
old = "        tu.assign_non_tensor(data, batch_num_tokens=batch_num_tokens.item())\n"
new = "        tu.assign_non_tensor(data, batch_num_tokens=max(batch_num_tokens.item(), 1))  # fully-masked batch: loss 0, not 0/0\n"
if new in s: print("verl Megatron loss normalization already clamps the token count")
elif s.count(old) == 1: f.write_text(s.replace(old, new)); print("patched verl Megatron loss normalization for fully-masked batches")
else: raise SystemExit("verl Megatron engine changed; refusing to patch " + str(f))
f = pathlib.Path("/workspace/uni-agent/verl/verl/trainer/ppo/v1/trainer_separate_async.py"); s = f.read_text()
old = 'standalone replicas only",\n                flush=True,\n            )'
new = 'standalone replicas only",\n            )'
if new in s and old not in s: print("verl separate_async logger call already fixed")
elif s.count(old) == 1: f.write_text(s.replace(old, new)); print("patched verl separate_async logger call (flush kwarg) on the hybrid_engine=False path")
else: raise SystemExit("verl separate_async trainer changed; refusing to patch " + str(f))
PY
}

qwen_patch_verl_long_sequence() {
  if [ "$MAX_MODEL_LEN" -le 49152 ]; then
    echo "MAX_MODEL_LEN=$MAX_MODEL_LEN: long-sequence verl patches not needed"
    return 0
  fi
  python3 - <<'PY'
import pathlib
f = pathlib.Path("/workspace/uni-agent/verl/verl/workers/engine/megatron/transformer_impl.py"); s = f.read_text()
anchor = '        assert torch.all(temperature > 0).item(), f"temperature tensor must be positive. Got {temperature}"\n'
inject = anchor + (
    "        if not calculate_sum_pi_squared and not distillation_use_topk and not distillation_only:\n"
    "            log_probs, entropy = _InplaceChunkedLogitsProcessorFn.apply(logits, label, temperature, calculate_entropy, 2048)\n"
    "            ret = {}\n"
    "            if calculate_entropy:\n"
    '                ret["entropy"] = entropy\n'
    '            ret["log_probs"] = log_probs\n'
    "            return ret\n")
fn_def = '''
class _InplaceChunkedLogitsProcessorFn(torch.autograd.Function):
    @staticmethod
    def forward(ctx, logits, label, temperature, calculate_entropy: bool, chunk_size: int = 2048):
        import torch.distributed as dist
        from megatron.core import parallel_state as mpu
        tp_group = mpu.get_tensor_model_parallel_group()
        tp_rank = mpu.get_tensor_model_parallel_rank()
        seq_len = logits.shape[1]
        vocab_per_tp = logits.shape[-1]
        vocab_start = tp_rank * vocab_per_tp
        vocab_end = vocab_start + vocab_per_tp

        t_full = temperature.unsqueeze(dim=-1).to(logits.dtype)
        log_probs = torch.empty(logits.shape[:2], dtype=logits.dtype, device=logits.device)
        entropy = torch.empty(logits.shape[:2], dtype=logits.dtype, device=logits.device) if calculate_entropy else None

        for i in range(0, seq_len, chunk_size):
            c_logits = logits[:, i : i + chunk_size, :]
            c_label = label[:, i : i + chunk_size]
            c_temp = t_full[:, i : i + chunk_size, :] if (t_full.ndim == 3 and t_full.shape[1] == seq_len) else t_full
            c_logits.div_(c_temp)

            logits_max = c_logits.max(dim=-1, keepdim=True).values
            dist.all_reduce(logits_max, op=dist.ReduceOp.MAX, group=tp_group)
            exp_logits = (c_logits - logits_max).exp_()
            sum_exp = exp_logits.sum(dim=-1, keepdim=True)
            dist.all_reduce(sum_exp, op=dist.ReduceOp.SUM, group=tp_group)
            log_z = logits_max + sum_exp.log()

            if calculate_entropy:
                softmax = exp_logits.div_(sum_exp)
                sum_pz = (softmax * c_logits).sum(dim=-1, keepdim=True)
                dist.all_reduce(sum_pz, op=dist.ReduceOp.SUM, group=tp_group)
                entropy[:, i : i + chunk_size] = (log_z - sum_pz).squeeze(dim=-1)

            target_mask = (c_label < vocab_start) | (c_label >= vocab_end)
            masked_target = c_label.clone() - vocab_start
            masked_target[target_mask] = 0
            pred_logits = c_logits.gather(dim=-1, index=masked_target.unsqueeze(dim=-1)).squeeze(dim=-1)
            pred_logits[target_mask] = 0.0
            dist.all_reduce(pred_logits, op=dist.ReduceOp.SUM, group=tp_group)
            log_probs[:, i : i + chunk_size] = pred_logits - log_z.squeeze(dim=-1)
            del exp_logits, logits_max, sum_exp, log_z, pred_logits

        if logits.requires_grad:
            ctx.save_for_backward(logits, label, temperature)
            ctx.calculate_entropy = calculate_entropy
            ctx.chunk_size = chunk_size
        return log_probs, entropy

    @staticmethod
    def backward(ctx, grad_log_probs, grad_entropy):
        import torch.distributed as dist
        from megatron.core import parallel_state as mpu
        logits, label, temperature = ctx.saved_tensors
        calculate_entropy = ctx.calculate_entropy
        chunk_size = ctx.chunk_size
        tp_group = mpu.get_tensor_model_parallel_group()
        tp_rank = mpu.get_tensor_model_parallel_rank()
        seq_len = logits.shape[1]
        vocab_per_tp = logits.shape[-1]
        vocab_start = tp_rank * vocab_per_tp
        vocab_end = vocab_start + vocab_per_tp

        t_full = temperature.unsqueeze(dim=-1).to(logits.dtype)
        for i in range(0, seq_len, chunk_size):
            c_logits = logits[:, i : i + chunk_size, :]
            c_label = label[:, i : i + chunk_size]
            c_temp = t_full[:, i : i + chunk_size, :] if (t_full.ndim == 3 and t_full.shape[1] == seq_len) else t_full

            logits_max = c_logits.max(dim=-1, keepdim=True).values
            dist.all_reduce(logits_max, op=dist.ReduceOp.MAX, group=tp_group)
            exp_logits = (c_logits - logits_max).exp_()
            sum_exp = exp_logits.sum(dim=-1, keepdim=True)
            dist.all_reduce(sum_exp, op=dist.ReduceOp.SUM, group=tp_group)
            softmax = exp_logits.div_(sum_exp)

            g_lp = grad_log_probs[:, i : i + chunk_size].unsqueeze(dim=-1).to(c_logits.dtype)
            if calculate_entropy and grad_entropy is not None:
                sum_pz = (softmax * c_logits).sum(dim=-1, keepdim=True)
                dist.all_reduce(sum_pz, op=dist.ReduceOp.SUM, group=tp_group)
                g_ent = grad_entropy[:, i : i + chunk_size].unsqueeze(dim=-1).to(c_logits.dtype)
                c_logits.sub_(sum_pz).mul_(softmax).mul_(-g_ent)
                c_logits.sub_(softmax.mul_(g_lp))
            else:
                c_logits.copy_(softmax.mul_(-g_lp))

            target_mask = (c_label < vocab_start) | (c_label >= vocab_end)
            masked_target = c_label.clone() - vocab_start
            masked_target[target_mask] = 0
            g_lp_masked = g_lp.masked_fill(target_mask.unsqueeze(dim=-1), 0.0)
            c_logits.scatter_add_(-1, masked_target.unsqueeze(dim=-1), g_lp_masked)
            c_logits.div_(c_temp)
            del exp_logits, softmax, logits_max, sum_exp

        return logits.view(logits.shape), None, None, None, None
'''
if "_InplaceChunkedLogitsProcessorFn" in s: print("verl Megatron log-probs already chunked")
elif s.count(anchor) == 1: s = s.replace(anchor, inject, 1) + "\n" + fn_def; print("patched verl Megatron log-probs to run in 2,048-token chunks")
else: raise SystemExit("verl Megatron logits processor changed; refusing to patch " + str(f))
old = "        losses_reduced = forward_backward_func(\n"
new = ("        torch.cuda.empty_cache()\n"
       "        try:\n"
       "            torch.cuda.memory._set_allocator_settings('expandable_segments:True')\n"
       "        except Exception as exc:\n"
       "            logger.warning_once(f'expandable_segments could not be enabled for forward-backward: {exc!r}')\n"
       "        losses_reduced = forward_backward_func(\n")
if new in s: print("verl Megatron forward-backward already enables expandable segments")
elif s.count(old) == 1: s = s.replace(old, new, 1); print("patched verl Megatron forward-backward to enable expandable segments on entry")
else: raise SystemExit("verl Megatron forward-backward changed; refusing to patch " + str(f))
old = ("        if enable_routing_replay:\n"
       "            RouterReplay.clear_global_indices()\n"
       "            RouterReplay.clear_global_router_replay_action()\n"
       "        return output\n")
new = ("        if enable_routing_replay:\n"
       "            RouterReplay.clear_global_indices()\n"
       "            RouterReplay.clear_global_router_replay_action()\n"
       "        torch.cuda.empty_cache()\n"
       "        try:\n"
       "            torch.cuda.memory._set_allocator_settings('expandable_segments:False')\n"
       "        except Exception as exc:\n"
       "            logger.warning_once(f'expandable_segments could not be reset after forward-backward: {exc!r}')\n"
       "        return output\n")
if new in s: print("verl Megatron forward-backward already resets expandable segments")
elif s.count(old) == 1: s = s.replace(old, new, 1); print("patched verl Megatron forward-backward to reset expandable segments on exit")
else: raise SystemExit("verl Megatron forward-backward exit changed; refusing to patch " + str(f))
f.write_text(s)
f = pathlib.Path("/workspace/uni-agent/verl/verl/models/mcore/util.py"); s = f.read_text()
old = ("    attention_mask = torch.zeros_like(input_ids_bshd, dtype=torch.bool)\n"
       "    for i, seqlen in enumerate(seqlens_in_batch):\n"
       "        attention_mask[i, :seqlen] = True\n\n"
       "    return input_ids_bshd, attention_mask\n")
new = ("    attention_mask = torch.zeros_like(input_ids_bshd, dtype=torch.bool)\n"
       "    for i, seqlen in enumerate(seqlens_in_batch):\n"
       "        attention_mask[i, :seqlen] = True\n\n"
       "    _dp_rk = mpu.get_data_parallel_rank() if torch.distributed.is_initialized() else 0\n"
       "    _seq_idx = torch.arange(int(input_ids_bshd.shape[1]), device=input_ids_bshd.device, dtype=input_ids_bshd.dtype).unsqueeze(0)\n"
       "    _pseudo = (_seq_idx * 131 + _dp_rk * 997) % 32768\n"
       "    input_ids_bshd = torch.where(attention_mask, input_ids_bshd, _pseudo)\n\n"
       "    return input_ids_bshd, attention_mask\n")
if new in s: print("verl BSHD padding already spreads pad ids across experts")
elif s.count(old) == 1: f.write_text(s.replace(old, new, 1)); print("patched verl BSHD padding to spread pad token ids across experts")
else: raise SystemExit("verl BSHD mask builder changed; refusing to patch " + str(f))
PY
}

qwen_verify_imports() {
  python3 - <<'PY'
import importlib
for m in ("verl.trainer.main_ppo", "fla", "megatron.bridge", "cupy", "swebench", "ate_env_rl", "uni_agent_substrate.provider"):
    importlib.import_module(m)
from uni_agent.sandbox.registry import get_sandbox_cls; from uni_agent.tasks.registry import get_task_cls
import verl, vllm, transformers
print("ok:", "verl", verl.__version__, "vllm", vllm.__version__, "transformers", transformers.__version__,
      get_sandbox_cls("ate_env").__name__, get_task_cls("r2e_gym").__name__)
PY
}

# Probe ate-env-api with a unique environment on ATE_TEMPLATE (and optional
# rootfs image + wake-budget retry loop).
# Args: <endpoint> <template> <actor_prefix> [probe_image] [start_wait_s]
qwen_probe_ate_env() {
  local endpoint="$1" template="$2" prefix="$3" probe_image="${4:-}" start_wait_s="${5:-0}"
  python3 - "$endpoint" "$template" "$prefix" "$probe_image" "$start_wait_s" <<'PY'
import asyncio, os, sys, time, uuid
from ate_env_rl import Client
from ate_env_rl.errors import EnvError

endpoint, template, prefix, image, wait_s = sys.argv[1:6]
wait_budget = float(wait_s or 0)


async def probe():
    token = os.environ.get("SUBSTRATE_ENV_AUTH_TOKEN") or None
    c = Client(endpoint, auth_token=token) if token else Client(endpoint)
    create_kwargs = {"template_name": template}
    if image:
        create_kwargs["rootfs_image"] = image
    env = await c.create(f"{prefix}-probe-{uuid.uuid4().hex[:8]}", **create_kwargs)
    t0 = time.monotonic()
    attempt = 0
    shell_timeout = 600 if image else 120
    try:
        while True:
            attempt += 1
            try:
                r = await env.shell("echo 42", timeout=shell_timeout)
                break
            except EnvError as exc:
                if wait_budget <= 0 or "did not answer within the wake budget" not in str(exc) or time.monotonic() - t0 > wait_budget:
                    raise
                print(f"probe: sandbox pool busy, waiting ({time.monotonic() - t0:.0f}s so far, attempt {attempt}): {str(exc)[:160]}")
                await asyncio.sleep(10)
        assert r.exit_code == 0 and "42" in r.stdout, (r.exit_code, r.stdout, r.stderr)
    finally:
        for _ in range(12):  # delete is Aborted while the actor is still mid-resume
            try:
                await env.delete()
                break
            except EnvError as exc:
                if "another operation is in progress" not in str(exc):
                    break
                await asyncio.sleep(10)
        await c.close()
    if image:
        print(f"ate-env-api probe ok in {time.monotonic() - t0:.0f}s: {endpoint}, template {template}, image {image.rsplit('/', 1)[-1][:48]}")
    else:
        print(f"ate-env-api probe ok: {endpoint}")


asyncio.run(probe())
PY
}

# Download MODEL_ID@MODEL_REVISION into MODEL_PATH.
# Optional env:
#   CHECK_DISK_SPACE=1  verify /workspace has > 1.15 * checkpoint + 50 GB free
#   DRY_RUN=1           download config + tokenizer only
qwen_download_model() {
  echo "=== Phase 2: model $MODEL_ID ==="
  MODEL_PATH="/workspace/models/${MODEL_ID##*/}"
  DRY_RUN="${DRY_RUN:-0}" CHECK_DISK_SPACE="${CHECK_DISK_SPACE:-0}" \
    python3 - "$MODEL_ID" "$MODEL_REVISION" "$MODEL_PATH" <<'PY'
import os, shutil, sys, time
from huggingface_hub import HfApi, snapshot_download

model_id, revision, model_path = sys.argv[1:4]
if os.environ.get("DRY_RUN") == "1":
    snapshot_download(repo_id=model_id, revision=revision, local_dir=model_path, allow_patterns=["*.json", "*.txt", "*.py", "merges.txt"])
    print("dry run: downloaded config/tokenizer only")
    raise SystemExit
if os.environ.get("CHECK_DISK_SPACE") == "1":
    need = sum((s.size or 0) for s in HfApi().model_info(model_id, revision=revision, files_metadata=True).siblings)
    free = shutil.disk_usage("/workspace").free
    print(f"checkpoint {need/1e9:.0f} GB, free under /workspace {free/1e9:.0f} GB", flush=True)
    assert free > need * 1.15 + 50e9, "not enough ephemeral storage for the checkpoint: raise the pod's ephemeral-storage request / give the node pool local SSD"
    t = time.time()
    snapshot_download(repo_id=model_id, revision=revision, local_dir=model_path, max_workers=16)
    print(f"model ready: {model_path} ({(time.time()-t)/60:.1f} min, {need/1e9/max(time.time()-t,1):.2f} GB/s)", flush=True)
else:
    snapshot_download(repo_id=model_id, revision=revision, local_dir=model_path)
    print(f"model ready: {model_path}")
PY
}

# Populate FP8_OVERRIDES from $MODEL_PATH/config.json when ROLLOUT_QUANT is set.
qwen_build_fp8_overrides() {
  FP8_OVERRIDES=()
  [ -n "${ROLLOUT_QUANT:-}" ] || return 0
  local cfg_path="${1:-$MODEL_PATH/config.json}"
  local out_file="${2:-/workspace/fp8_overrides.txt}"
  python3 - "$cfg_path" > "$out_file" <<'PY'
import json, sys
cfg = json.load(open(sys.argv[1]))
text, vis = cfg.get("text_config", cfg), cfg.get("vision_config") or {}
keep = ["lm_head", "model.language_model.embed_tokens"]
for i, kind in enumerate(text["layer_types"]):
    p = f"model.language_model.layers.{i}"
    if kind == "linear_attention":
        keep += [f"{p}.linear_attn.conv1d", f"{p}.linear_attn.in_proj_a", f"{p}.linear_attn.in_proj_b"]
    keep += [f"{p}.mlp.gate", f"{p}.mlp.shared_expert_gate"]
for i in range(vis.get("depth", 0)):
    p = f"model.visual.blocks.{i}"
    keep += [f"{p}.attn.proj", f"{p}.attn.qkv", f"{p}.mlp.linear_fc1", f"{p}.mlp.linear_fc2"]
if vis:
    keep += ["model.visual.merger.linear_fc1", "model.visual.merger.linear_fc2", "model.visual.patch_embed.proj", "model.visual.pos_embed"]
for i in range(text.get("mtp_num_hidden_layers", 0) or 0):
    keep += ["mtp.fc", f"mtp.layers.{i}.mlp.gate", f"mtp.layers.{i}.mlp.shared_expert_gate"]
q = "+actor_rollout_ref.rollout.engine_kwargs.vllm.hf_overrides.quantization_config."
print(q + "quant_method=fp8")
print(q + "activation_scheme=dynamic")
print(q + "fmt=e4m3")
print(q + "weight_block_size=[128,128]")
print(q + "modules_to_not_convert=[" + ",".join(f"'{m}'" for m in keep) + "]")
print(f"fp8: {len(keep)} modules kept in bf16", file=sys.stderr)
PY
  # shellcheck disable=SC2034
  mapfile -t FP8_OVERRIDES < "$out_file"
}

# Populate PP_SPLIT from $MODEL_PATH/config.json when TRAIN_PP > 1.
qwen_build_pp_split_overrides() {
  PP_SPLIT=()
  [ "${TRAIN_PP:-1}" -gt 1 ] || return 0
  local cfg_path="${1:-$MODEL_PATH/config.json}"
  local edge
  edge=$(python3 - "$cfg_path" "$TRAIN_PP" "${PP_EDGE_LAYERS:-}" <<'PY'
import json, sys
cfg = json.load(open(sys.argv[1]))
cfg = cfg.get("text_config", cfg)
L, pp, forced = cfg["num_hidden_layers"], int(sys.argv[2]), sys.argv[3]
def ok(e):
    return (pp == 2 and 2 * e == L) or (pp > 2 and e >= 1 and (L - 2 * e) % (pp - 2) == 0 and (L - 2 * e) // (pp - 2) >= 1)
if forced:
    e = int(forced)
    assert ok(e), f"PP_EDGE_LAYERS={e} does not split {L} layers over PP={pp}"
elif L % pp == 0:
    e = 0
else:
    e = next((x for x in range(L // pp, 0, -1) if ok(x)), None)
    assert e, f"no uneven split of {L} layers over PP={pp}"
print(e)
PY
  )
  if [ "$edge" != "0" ]; then
    echo "pipeline split: first/last stage $edge layers"
    # shellcheck disable=SC2034
    PP_SPLIT=(
      +actor_rollout_ref.actor.megatron.override_transformer_config.num_layers_in_first_pipeline_stage="$edge"
      +actor_rollout_ref.actor.megatron.override_transformer_config.num_layers_in_last_pipeline_stage="$edge"
      +actor_rollout_ref.actor.megatron.override_transformer_config.account_for_embedding_in_pipeline_split=False
      +actor_rollout_ref.actor.megatron.override_transformer_config.account_for_loss_in_pipeline_split=False
    )
  fi
}

# Unpack images.json (or images.json.gz) and render task_config.yaml safely.
# Optional args: <cfg_dir> <agent_dir> [images_dir]
# (defaults: /workspace/cfg /workspace/agent /workspace/cfg-images)
qwen_render_task_config() {
  local cfg_dir="${1:-/workspace/cfg}"
  local agent_dir="${2:-/workspace/agent}"
  local images_dir="${3:-/workspace/cfg-images}"
  mkdir -p "$agent_dir"
  if [ -f "$images_dir/images.json.gz" ]; then
    gunzip -c "$images_dir/images.json.gz" > "$agent_dir/images.json"
  elif [ -f "$images_dir/images.json" ]; then
    cp "$images_dir/images.json" "$agent_dir/images.json"
  elif [ -f "$cfg_dir/images.json.gz" ]; then
    gunzip -c "$cfg_dir/images.json.gz" > "$agent_dir/images.json"
  elif [ -f "$cfg_dir/images.json" ]; then
    cp "$cfg_dir/images.json" "$agent_dir/images.json"
  else
    echo "missing images.json(.gz) in $images_dir or $cfg_dir" >&2
    exit 1
  fi
  export ATE_ENV_IMAGE_DIGESTS="$agent_dir/images.json"
  python3 - "$cfg_dir/task_config.yaml" "$agent_dir/task_config.yaml" \
    "$ATE_ENV_ENDPOINT" "$ATE_TEMPLATE" "${ACTOR_PREFIX}" "${AGENT_MAX_STEPS:-100}" "${SANDBOX_START_WAIT_S:-}" <<'PY'
import json, pathlib, re, sys

src, dst, endpoint, template, actor_prefix, max_steps_raw, start_wait_raw = sys.argv[1:8]
try:
    max_steps = int(max_steps_raw)
except ValueError as exc:
    raise SystemExit(f"AGENT_MAX_STEPS must be an integer, got {max_steps_raw!r}") from exc
if max_steps < 1:
    raise SystemExit(f"AGENT_MAX_STEPS must be >= 1, got {max_steps}")

start_wait_line = ""
if start_wait_raw:
    try:
        start_wait = int(start_wait_raw)
    except ValueError as exc:
        raise SystemExit(f"SANDBOX_START_WAIT_S must be an integer, got {start_wait_raw!r}") from exc
    start_wait_line = f"      start_wait_s: {start_wait}"

subs = {
    "__ATE_ENV_ENDPOINT__": json.dumps(endpoint, ensure_ascii=False),
    "__ATE_TEMPLATE__": json.dumps(template, ensure_ascii=False),
    "__ACTOR_PREFIX__": json.dumps(actor_prefix, ensure_ascii=False),
    "__AGENT_MAX_STEPS__": str(max_steps),
}
subs_re = re.compile("|".join(re.escape(k) for k in subs))

out_lines: list[str] = []
for line in pathlib.Path(src).read_text(encoding="utf-8").splitlines():
    if line == "__SANDBOX_START_WAIT_LINE__":
        if start_wait_line:
            out_lines.append(start_wait_line)
        continue
    out_lines.append(subs_re.sub(lambda m: subs[m.group(0)], line))

pathlib.Path(dst).write_text("\n".join(out_lines) + "\n", encoding="utf-8")
PY
}

qwen_build_datasets() {
  local seed_args=()
  if [ -n "${TRAIN_SEED:-}" ]; then
    seed_args=(--shuffle-seed "$TRAIN_SEED")
  fi
  local dataset_args=()
  if [ -n "${TRAIN_DATASET:-}" ]; then
    dataset_args=(--dataset "$TRAIN_DATASET")
  fi
  python3 -m uni_agent_substrate.datasets --source "$TRAIN_SOURCE" --split "$TRAIN_SPLIT" \
    ${dataset_args[@]+"${dataset_args[@]}"} ${seed_args[@]+"${seed_args[@]}"} \
    --max-instances "$TRAIN_INSTANCES" --image-digests /workspace/agent/images.json --out /workspace/data/train.parquet
  python3 -m uni_agent_substrate.datasets --source swe_bench --max-instances "$VAL_TASKS" \
    --exclude-file /workspace/cfg/offline-exclusions.txt \
    --image-digests /workspace/agent/images.json --out /workspace/data/val.parquet
}

qwen_ray_worker_join() {
  echo "=== worker: join Ray head $RAY_HEAD_HOST:$RAY_PORT ==="
  for _ in $(seq 1 360); do
    if getent hosts "$RAY_HEAD_HOST" >/dev/null; then break; else sleep 10; fi
  done
  ray start --address="$RAY_HEAD_HOST:$RAY_PORT" --num-gpus=8 --num-cpus="$RAY_CPUS" --block || true
  echo "=== worker done ==="
  exit 0
}

# Start Ray head, wait for NNODES GPU nodes, and optionally replicate
# /workspace/data/*.parquet to every node (REPLICATE_DATASETS=1).
qwen_ray_head_start_and_wait() {
  echo "=== Phase 4: Ray head + wait for $NNODES GPU nodes ==="
  ray start --head --port="$RAY_PORT" --num-gpus=8 --num-cpus="$RAY_CPUS" --disable-usage-stats
  export RAY_ADDRESS="127.0.0.1:$RAY_PORT"
  NNODES="$NNODES" REPLICATE_DATASETS="${REPLICATE_DATASETS:-0}" python3 - <<'WAIT'
import os, pathlib, time, ray
ray.init(address=os.environ["RAY_ADDRESS"], log_to_driver=False)
need, deadline = int(os.environ["NNODES"]), time.time() + int(os.environ["NODE_WAIT_S"])
while True:
    alive = [n for n in ray.nodes() if n["Alive"] and n["Resources"].get("GPU", 0) > 0]
    print(f"ray nodes with GPUs: {len(alive)}/{need}", [(n["NodeManagerAddress"], n["Resources"].get("GPU")) for n in alive], flush=True)
    if len(alive) >= need:
        break
    assert time.time() < deadline, f"only {len(alive)} GPU nodes joined within NODE_WAIT_S"
    time.sleep(15)
if os.environ.get("REPLICATE_DATASETS") == "1":
    from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy
    files = {str(f): f.read_bytes() for f in pathlib.Path("/workspace/data").glob("*.parquet")}
    @ray.remote(num_cpus=0)
    def put(blobs):
        for path, data in blobs.items():
            pathlib.Path(path).parent.mkdir(parents=True, exist_ok=True)
            pathlib.Path(path).write_bytes(data)
        return True
    ray.get([put.options(scheduling_strategy=NodeAffinitySchedulingStrategy(node_id=n["NodeID"], soft=False)).remote(files) for n in alive])
    print(f"dataset files replicated to {len(alive)} nodes: {sorted(files)}", flush=True)
WAIT
}

# Build the shared verl Hydra OVERRIDES array. Recipes append any
# recipe-specific overrides via RAY_EXTRA_OVERRIDES, MODEL_EXTRA_OVERRIDES,
# ROLLOUT_EXTRA_OVERRIDES, ACTOR_EXTRA_OVERRIDES, and TRAINER_EXTRA_OVERRIDES.
qwen_build_common_verl_overrides() {
  local tokens_per_gpu=$((MAX_MODEL_LEN / TRAIN_CP))
  local hybrid=()
  if [ "${ROLLOUT_HYBRID_FLAGS:-1}" = "1" ]; then
    hybrid=(
      +actor_rollout_ref.rollout.engine_kwargs.vllm.compilation_config.cudagraph_mode=FULL_DECODE_ONLY
      +actor_rollout_ref.rollout.engine_kwargs.vllm.mamba_cache_mode=align
    )
  fi
  local nccl_if=()
  # Quoted so comma-separated interface lists (e.g. eth0,eth1) are not parsed by Hydra as a sweep.
  [ -n "${NCCL_SOCKET_IFNAME:-}" ] && nccl_if+=("+ray_kwargs.ray_init.runtime_env.env_vars.NCCL_SOCKET_IFNAME='$NCCL_SOCKET_IFNAME'")
  [ -n "${GLOO_SOCKET_IFNAME:-}" ] && nccl_if+=("+ray_kwargs.ray_init.runtime_env.env_vars.GLOO_SOCKET_IFNAME='$GLOO_SOCKET_IFNAME'")
  local auth_env=()
  [ -n "${SUBSTRATE_ENV_AUTH_TOKEN:-}" ] && auth_env=("+ray_kwargs.ray_init.runtime_env.env_vars.SUBSTRATE_ENV_AUTH_TOKEN=$SUBSTRATE_ENV_AUTH_TOKEN")

  OVERRIDES=(
    model_engine=megatron
    ${auth_env[@]+"${auth_env[@]}"}
    '+ray_kwargs.ray_init.runtime_env.env_vars.HF_HUB_OFFLINE="1"'
    "+ray_kwargs.ray_init.runtime_env.env_vars.SANDBOX_STARTUP_CONCURRENCY=\"$SANDBOX_STARTUP_CONCURRENCY\""
    ${RAY_EXTRA_OVERRIDES[@]+"${RAY_EXTRA_OVERRIDES[@]}"}
    "+ray_kwargs.ray_init.runtime_env.env_vars.ATE_ENV_IMAGE_DIGESTS=$ATE_ENV_IMAGE_DIGESTS"
    '+ray_kwargs.ray_init.runtime_env.env_vars.VLLM_DISABLE_COMPILE_CACHE="1"'
    '+ray_kwargs.ray_init.runtime_env.env_vars.CUDA_DEVICE_MAX_CONNECTIONS="1"'
    ${nccl_if[@]+"${nccl_if[@]}"}
    trainer.use_v1=True
    trainer.v1.trainer_mode=separate_async
    ${MODEL_EXTRA_OVERRIDES[@]+"${MODEL_EXTRA_OVERRIDES[@]}"}
    trainer.v1.separate_async.num_warmup_batches=1
    trainer.v1.separate_async.parameter_sync_step="$SYNC_STEP"
    trainer.v1.sampler.max_off_policy_threshold=16
    transfer_queue.enable=True
    actor_rollout_ref.nccl_timeout=9600
    actor_rollout_ref.model.path="$MODEL_PATH"
    actor_rollout_ref.model.trust_remote_code=True
    actor_rollout_ref.model.use_remove_padding=False
    +actor_rollout_ref.model.override_config.model_config.max_position_embeddings="$MAX_MODEL_LEN"
    data.train_files=/workspace/data/train.parquet
    data.val_files=/workspace/data/val.parquet
    data.prompt_key=prompt
    data.return_raw_chat=True
    data.truncation=left
    data.filter_overlong_prompts=True
    data.trust_remote_code=True
    data.dataloader_num_workers=0
    data.max_prompt_length="$PROMPT_LENGTH"
    data.max_response_length="$RESPONSE_LENGTH"
    data.train_batch_size="$TRAIN_BATCH"
    data.val_batch_size="$VAL_TASKS"
    actor_rollout_ref.rollout.name=vllm
    actor_rollout_ref.rollout.mode=async
    actor_rollout_ref.rollout.dtype=bfloat16
    actor_rollout_ref.rollout.nnodes="${NNODES_ROLLOUT:-1}"
    actor_rollout_ref.rollout.n_gpus_per_node=8
    actor_rollout_ref.rollout.tensor_model_parallel_size="$ROLLOUT_TP"
    ${ROLLOUT_EXTRA_OVERRIDES[@]+"${ROLLOUT_EXTRA_OVERRIDES[@]}"}
    actor_rollout_ref.rollout.gpu_memory_utilization="${ROLLOUT_GPU_MEM_UTIL:-0.8}"
    actor_rollout_ref.rollout.n="$ROLLOUT_N"
    actor_rollout_ref.rollout.prompt_length="$PROMPT_LENGTH"
    actor_rollout_ref.rollout.response_length="$RESPONSE_LENGTH"
    actor_rollout_ref.rollout.max_model_len="$MAX_MODEL_LEN"
    actor_rollout_ref.rollout.max_num_batched_tokens="${ROLLOUT_MAX_BATCHED_TOKENS:-$MAX_MODEL_LEN}"
    actor_rollout_ref.rollout.enable_chunked_prefill=True
    actor_rollout_ref.rollout.calculate_log_probs=True
    actor_rollout_ref.rollout.enforce_eager=False
    actor_rollout_ref.rollout.temperature=1.0
    actor_rollout_ref.rollout.top_p=1.0
    actor_rollout_ref.rollout.val_kwargs.n=1
    actor_rollout_ref.rollout.val_kwargs.do_sample=True
    actor_rollout_ref.rollout.val_kwargs.temperature=1.0
    actor_rollout_ref.rollout.val_kwargs.top_p=0.95
    actor_rollout_ref.rollout.checkpoint_engine.backend=nccl
    actor_rollout_ref.rollout.checkpoint_engine.update_weights_bucket_megabytes="${UPDATE_WEIGHTS_BUCKET_MB:-2048}"
    actor_rollout_ref.rollout.log_prob_micro_batch_size_per_gpu=1
    actor_rollout_ref.rollout.log_prob_use_dynamic_bsz=False
    actor_rollout_ref.rollout.log_prob_max_token_len_per_gpu="$tokens_per_gpu"
    ${hybrid[@]+"${hybrid[@]}"}
    actor_rollout_ref.rollout.multi_turn.enable=True
    actor_rollout_ref.rollout.multi_turn.max_parallel_calls=1
    ++actor_rollout_ref.rollout.multi_turn.format=qwen3_coder
    actor_rollout_ref.rollout.agent.num_workers="$AGENT_WORKERS"
    ++actor_rollout_ref.rollout.agent.agent_loop_manager_class=uni_agent.framework.entry.AgentFrameworkRolloutAdapter
    ++actor_rollout_ref.rollout.custom.agent_framework.gateway_count="$GATEWAYS"
    ++actor_rollout_ref.rollout.custom.agent_framework.log_dir=/workspace/results/agent-logs
    ++actor_rollout_ref.rollout.custom.agent_framework.allowed_request_sampling_param_keys="[temperature,top_p,top_k]"
    ++actor_rollout_ref.rollout.custom.agent_framework.agent_runners.task.runner_fqn=uni_agent.framework.task_runner.run_task
    ++actor_rollout_ref.rollout.custom.agent_framework.agent_runners.task.dispatch_mode=ray_task
    ++actor_rollout_ref.rollout.custom.agent_framework.agent_runners.task.max_concurrent_sessions="$SESSIONS"
    ++actor_rollout_ref.rollout.custom.agent_framework.agent_runners.task.session_timeout_seconds="${SESSION_TIMEOUT_S:-2400}"
    ++actor_rollout_ref.rollout.custom.agent_framework.agent_runners.task.trajectory_selection=longest
    ++actor_rollout_ref.rollout.custom.agent_framework.agent_runners.task.runner_kwargs.task_config_path=/workspace/agent/task_config.yaml
    "++actor_rollout_ref.rollout.custom.agent_framework.agent_runners.task.runner_kwargs.model_name=${MODEL_ID##*/}"
    ++actor_rollout_ref.rollout.custom.agent_framework.mask_unfinished_episode="${MASK_UNFINISHED_EPISODE:-False}"
    trainer.nnodes="${NNODES_TRAIN:-1}"
    trainer.n_gpus_per_node=8
    actor_rollout_ref.actor.megatron.use_mbridge=True
    actor_rollout_ref.actor.megatron.vanilla_mbridge=True
    actor_rollout_ref.actor.megatron.tensor_model_parallel_size="$TRAIN_TP"
    actor_rollout_ref.actor.megatron.pipeline_model_parallel_size="${TRAIN_PP:-1}"
    actor_rollout_ref.actor.megatron.context_parallel_size="$TRAIN_CP"
    actor_rollout_ref.actor.megatron.expert_model_parallel_size="$TRAIN_EP"
    actor_rollout_ref.actor.megatron.expert_tensor_parallel_size=1
    actor_rollout_ref.actor.megatron.use_remove_padding=False
    actor_rollout_ref.actor.megatron.param_offload="${PARAM_OFFLOAD:-True}"
    actor_rollout_ref.actor.megatron.optimizer_offload=True
    actor_rollout_ref.actor.megatron.dtype=bfloat16
    ++actor_rollout_ref.actor.megatron.override_transformer_config.attention_backend=auto
    +actor_rollout_ref.actor.megatron.override_transformer_config.moe_token_dispatcher_type=alltoall
    +actor_rollout_ref.actor.megatron.override_transformer_config.moe_grouped_gemm=True
    +actor_rollout_ref.actor.megatron.override_transformer_config.moe_permute_fusion=True
    +actor_rollout_ref.actor.megatron.override_transformer_config.recompute_method=uniform
    +actor_rollout_ref.actor.megatron.override_transformer_config.recompute_granularity=full
    +actor_rollout_ref.actor.megatron.override_transformer_config.recompute_num_layers=1
    ${ACTOR_EXTRA_OVERRIDES[@]+"${ACTOR_EXTRA_OVERRIDES[@]}"}
    actor_rollout_ref.actor.use_dynamic_bsz=False
    actor_rollout_ref.actor.ppo_micro_batch_size_per_gpu=1
    actor_rollout_ref.actor.ppo_max_token_len_per_gpu="$tokens_per_gpu"
    actor_rollout_ref.actor.ppo_mini_batch_size="$MINI_BATCH"
    actor_rollout_ref.actor.optim.lr=1e-6
    actor_rollout_ref.actor.optim.lr_decay_style=constant
    +actor_rollout_ref.actor.optim.override_optimizer_config.optimizer_offload_fraction=1.0
    +actor_rollout_ref.actor.optim.override_optimizer_config.optimizer_cpu_offload=True
    +actor_rollout_ref.actor.optim.override_optimizer_config.overlap_cpu_optimizer_d2h_h2d=True
    +actor_rollout_ref.actor.optim.override_optimizer_config.use_precision_aware_optimizer=True
    actor_rollout_ref.actor.use_kl_loss=False
    actor_rollout_ref.actor.entropy_coeff=0
    actor_rollout_ref.actor.loss_agg_mode=token-mean
    actor_rollout_ref.actor.checkpoint.strict=False
    algorithm.rollout_correction.rollout_is=token
    algorithm.rollout_correction.rollout_is_threshold=2.0
    actor_rollout_ref.ref.megatron.param_offload=True
    actor_rollout_ref.ref.megatron.tensor_model_parallel_size="$TRAIN_TP"
    actor_rollout_ref.ref.megatron.pipeline_model_parallel_size="${TRAIN_PP:-1}"
    actor_rollout_ref.ref.megatron.context_parallel_size="$TRAIN_CP"
    actor_rollout_ref.ref.megatron.expert_model_parallel_size="$TRAIN_EP"
    actor_rollout_ref.ref.megatron.expert_tensor_parallel_size=1
    actor_rollout_ref.ref.log_prob_micro_batch_size_per_gpu=1
    actor_rollout_ref.ref.log_prob_use_dynamic_bsz=False
    actor_rollout_ref.ref.log_prob_max_token_len_per_gpu="$tokens_per_gpu"
    algorithm.adv_estimator=grpo
    algorithm.use_kl_in_reward=False
    reward.reward_manager.name=dapo
    reward.custom_reward_function.path=pkg://uni_agent.framework.task_runner
    reward.custom_reward_function.name=score_from_runner_result
    trainer.val_before_train="${VAL_BEFORE_TRAIN:-True}"
    trainer.test_freq="$TOTAL_STEPS"
    trainer.total_epochs=1
    trainer.total_training_steps="$TOTAL_STEPS"
    trainer.save_freq=-1
    trainer.resume_mode=disable
    trainer.rollout_data_dir=/workspace/results/rollouts
    trainer.validation_data_dir=/workspace/results/val-rollouts
    trainer.logger='["console"]'
    trainer.project_name=verl-agentic-swe
    trainer.experiment_name="${EXPERIMENT_NAME:-$(echo "${MODEL_ID##*/}" | tr '[:upper:]' '[:lower:]')-react-substrate}"
    ${TRAINER_EXTRA_OVERRIDES[@]+"${TRAINER_EXTRA_OVERRIDES[@]}"}
  )
}

qwen_run_verl_train() {
  if [ "${DRY_RUN:-0}" = "1" ]; then
    local item
    for item in "${OVERRIDES[@]}"; do
      case "$item" in
        *SUBSTRATE_ENV_AUTH_TOKEN=*)
          printf '%s\n' "${item%%SUBSTRATE_ENV_AUTH_TOKEN=*}SUBSTRATE_ENV_AUTH_TOKEN=<redacted>"
          ;;
        *)
          printf '%s\n' "$item"
          ;;
      esac
    done
    if [ "${DRY_RUN_VERIFY_HYDRA:-0}" = "1" ]; then
      python3 /workspace/uni-agent/verl/scripts/print_cfg.py --config-name=ppo_megatron_trainer "${OVERRIDES[@]}" > /workspace/results/resolved_cfg.txt
      grep -nE "trainer_mode|quantization|pipeline_model_parallel_size|num_layers_in_(first|last)|nnodes" /workspace/results/resolved_cfg.txt | head -20
      echo "=== DRY_RUN OK ==="
    fi
    exit 0
  fi
  set +e   # capture the pipeline's exit code; set -e would exit before the DONE line and ray stop
  python3 -m verl.trainer.main_ppo --config-name=ppo_megatron_trainer "${OVERRIDES[@]}" \
    2>&1 | tee /workspace/results/train.log
  local rc=${PIPESTATUS[0]}
  set -e
  ray stop --force || true
  echo "=== DONE rc=$rc ==="
  exit "$rc"
}
